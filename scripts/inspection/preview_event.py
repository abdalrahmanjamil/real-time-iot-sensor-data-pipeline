import os
from pathlib import Path
import json
import h5py

DATA_DIR = Path(os.environ.get("IOT_DATA_DIR", r"D:\IOT Sensor"))
files = sorted(DATA_DIR.rglob("*.h5"), key=lambda path: path.stat().st_size)

if not files:
    raise FileNotFoundError(f"No HDF5 files found under: {DATA_DIR}")

file_path = files[0]

with h5py.File(file_path, "r") as h5_file:
    datasets = []

    def collect_dataset(name, obj):
        if isinstance(obj, h5py.Dataset):
            datasets.append((name, obj))

    h5_file.visititems(collect_dataset)

    if not datasets:
        raise ValueError(f"No datasets found in: {file_path}")

    dataset_path, dataset = datasets[0]
    vehicle_id, journey_id = dataset_path.split("/", maxsplit=1)

    for sample_index, row in enumerate(dataset[:3]):
        event = {
            "event_id": (
                f"{file_path.stem}:{vehicle_id}:{journey_id}:{sample_index}"
            ),
            "site_id": file_path.stem,
            "source_file": file_path.name,
            "vehicle_id": vehicle_id,
            "journey_id": journey_id,
            "sample_index": sample_index,
            "event_time_unix_s": float(row["unixtime_seconds"]),
            "relative_time_s": float(row["time_seconds"]),
            "acceleration_m_s2": {
                "left_vz": float(row["left_acc_vz"]),
                "right_vz": float(row["right_acc_vz"]),
                "left_vx": float(row["left_acc_vx"]),
                "right_vx": float(row["right_acc_vx"]),
                "left_vy": float(row["left_acc_vy"]),
                "right_vy": float(row["right_acc_vy"]),
            },
            "speed_m_s": float(row["speed"]),
            "distance_m": float(row["distance"]),
        }

        print(json.dumps(event))