import argparse
import json
import math
import os
import time
from pathlib import Path
from uuid import uuid4
import h5py
from kafka import KafkaProducer


DATA_DIR = Path(os.environ.get("IOT_DATA_DIR", r"D:\IOT Sensor"))
DEFAULT_TOPIC = "sensor.raw"
DEFAULT_CHUNK_ROWS = 256
PROGRESS_EVERY = 10_000


def parse_args():
    parser = argparse.ArgumentParser(
        description="Replay one HDF5 journey to Kafka in bounded chunks."
    )
    parser.add_argument(
        "--file",
        default=None,
        help="HDF5 filename or full path. Defaults to the smallest HDF5 file.",
    )
    parser.add_argument(
        "--dataset",
        default=None,
        help="HDF5 dataset path, for example /vehicle06/0000.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=100,
        help="Maximum rows to send; use 0 to send the complete journey.",
    )
    parser.add_argument(
        "--speed",
        type=float,
        choices=(1.0, 10.0, 100.0),
        default=1.0,
        help="Replay rate relative to source timestamps: 1, 10, or 100.",
    )
    parser.add_argument(
        "--chunk-rows",
        type=int,
        default=DEFAULT_CHUNK_ROWS,
        help="Rows read and acknowledged at a time.",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )
    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
    )
    args = parser.parse_args()

    if args.max_events < 0:
        parser.error("--max-events must be 0 or greater.")
    if args.chunk_rows <= 0:
        parser.error("--chunk-rows must be greater than 0.")
    return args


def discover_files():
    if not DATA_DIR.exists():
        raise FileNotFoundError(f"Dataset folder not found: {DATA_DIR}")
    return sorted(
        DATA_DIR.rglob("*.h5"),
        key=lambda path: (path.stat().st_size, str(path).lower()),
    )


def choose_file(file_arg, files):
    if not files:
        raise FileNotFoundError(f"No HDF5 files found under: {DATA_DIR}")
    if file_arg is None:
        return files[0]

    candidate = Path(file_arg)
    if candidate.is_file():
        return candidate

    matches = [
        path for path in files
        if path.name.lower() == file_arg.lower()
        or str(path.relative_to(DATA_DIR)).lower() == file_arg.lower()
    ]
    if not matches:
        raise FileNotFoundError(
            f"Could not find HDF5 file '{file_arg}' under {DATA_DIR}"
        )
    return matches[0]


def list_datasets(h5_file):
    paths = []

    def collect(name, obj):
        if isinstance(obj, h5py.Dataset):
            paths.append(name)

    h5_file.visititems(collect)
    return sorted(paths)


def finite_float(value):
    number = float(value)
    return number if math.isfinite(number) else None


def make_event(row, replay_id, file_path, vehicle_id, journey_id, sample_index):
    event_id = (
        f"{file_path.stem}:{vehicle_id}:{journey_id}:{sample_index}"
    )
    acceleration = {
        "left_vz": finite_float(row["left_acc_vz"]),
        "right_vz": finite_float(row["right_acc_vz"]),
        "left_vx": finite_float(row["left_acc_vx"]),
        "right_vx": finite_float(row["right_acc_vx"]),
        "left_vy": finite_float(row["left_acc_vy"]),
        "right_vy": finite_float(row["right_acc_vy"]),
    }

    return {
        "schema_version": 1,
        "event_id": event_id,
        "replay_id": replay_id,
        "ingest_id": f"{replay_id}:{event_id}",
        "site_id": file_path.stem,
        "source_file": file_path.name,
        "vehicle_id": vehicle_id,
        "journey_id": journey_id,
        "sample_index": sample_index,
        "event_time_unix_s": finite_float(row["unixtime_seconds"]),
        "relative_time_s": finite_float(row["time_seconds"]),
        "acceleration_m_s2": acceleration,
        "speed_m_s": finite_float(row["speed"]),
        "distance_m": finite_float(row["distance"]),
    }


def main():
    args = parse_args()
    file_path = choose_file(args.file, discover_files())
    replay_id = uuid4().hex
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        acks="all",
        retries=5,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, allow_nan=False, separators=(",", ":")
        ).encode("utf-8"),
    )

    sent = 0
    started_at = time.monotonic()
    next_report = PROGRESS_EVERY

    try:
        with h5py.File(file_path, "r") as h5_file:
            datasets = list_datasets(h5_file)
            if not datasets:
                raise ValueError(f"No datasets found in: {file_path}")

            dataset_path = (
                args.dataset.strip("/")
                if args.dataset
                else datasets[0]
            )
            if dataset_path not in datasets:
                raise KeyError(
                    f"Dataset '/{dataset_path}' not found in {file_path.name}. "
                    f"Available examples: {', '.join(datasets[:5])}"
                )

            dataset = h5_file[dataset_path]
            vehicle_id, journey_id = dataset_path.split("/", maxsplit=1)
            total_rows = int(dataset.shape[0])
            limit = (
                total_rows
                if args.max_events == 0
                else min(args.max_events, total_rows)
            )
            journey_key = f"{file_path.stem}:{vehicle_id}:{journey_id}"
            first_relative_time = finite_float(
                dataset[0]["time_seconds"]
            ) if limit else 0.0

            print(f"Source file: {file_path}", flush=True)
            print(f"Journey: /{dataset_path}", flush=True)
            print(f"Rows in journey: {total_rows}", flush=True)
            print(f"Events to send: {limit}", flush=True)
            print(f"Replay speed: {args.speed}x", flush=True)
            print(f"Replay ID: {replay_id}", flush=True)

            for start in range(0, limit, args.chunk_rows):
                end = min(start + args.chunk_rows, limit)
                rows = dataset[start:end]
                pending = []

                for offset, row in enumerate(rows):
                    sample_index = start + offset
                    relative_time = finite_float(row["time_seconds"])

                    if relative_time is not None and first_relative_time is not None:
                        target_time = started_at + max(
                            0.0, relative_time - first_relative_time
                        ) / args.speed
                        delay = target_time - time.monotonic()
                        if delay > 0:
                            time.sleep(delay)

                    event = make_event(
                        row,
                        replay_id,
                        file_path,
                        vehicle_id,
                        journey_id,
                        sample_index,
                    )
                    pending.append(
                        producer.send(
                            args.topic,
                            key=journey_key,
                            value=event,
                        )
                    )

                for future in pending:
                    future.get(timeout=60)
                sent += len(pending)

                if sent >= next_report or sent == limit:
                    elapsed = max(time.monotonic() - started_at, 0.001)
                    rate = sent / elapsed
                    print(
                        f"Progress: {sent}/{limit} events "
                        f"({rate:.0f} events/sec)",
                        flush=True,
                    )
                    while next_report <= sent:
                        next_report += PROGRESS_EVERY

    finally:
        producer.flush(timeout=60)
        producer.close(timeout=60)

    elapsed = max(time.monotonic() - started_at, 0.001)
    print(f"Sent {sent} events to Kafka topic '{args.topic}'.")
    print(f"Elapsed seconds: {elapsed:.1f}")
    print(f"Average rate: {sent / elapsed:.0f} events/sec")


if __name__ == "__main__":
    main()