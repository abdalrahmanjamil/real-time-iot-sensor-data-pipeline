"""Wait until the streaming job has landed every event of a replay.

Replaces the fixed ``sleep 60``: succeeds as soon as accepted (Silver, unique
ingest_id) + quarantined events reach the number the producer sent, and fails
after --timeout-seconds so Airflow can retry or alert.

Usage:
  python src/batch/wait_for_replay.py --replay-id ID --expected-events N
         [--timeout-seconds 1800] [--poll-seconds 15]
"""

import argparse
import time

import _bootstrap  # noqa: F401
from pyspark.sql import functions as F

from src.common import settings


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay-id", required=True)
    parser.add_argument("--expected-events", type=int, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=1800)
    parser.add_argument("--poll-seconds", type=int, default=15)
    return parser.parse_args(argv)


def landed_events(spark, replay_id):
    accepted = 0
    quarantined = 0
    if settings.table_exists(spark, "silver"):
        accepted = (
            settings.read_table(spark, "silver")
            .filter(F.col("replay_id") == replay_id)
            .select("ingest_id")
            .distinct()
            .count()
        )
    if settings.table_exists(spark, "quarantine"):
        quarantined = (
            settings.read_table(spark, "quarantine")
            .filter(F.col("replay_id") == replay_id)
            .count()
        )
    return accepted, quarantined


def main(argv=None):
    args = parse_args(argv)
    if args.expected_events <= 0:
        raise SystemExit("--expected-events must be greater than 0.")
    spark = settings.build_spark("WaitForIoTReplay")
    deadline = time.monotonic() + args.timeout_seconds

    while True:
        try:
            accepted, quarantined = landed_events(spark, args.replay_id)
        except Exception as error:  # Files may be mid-commit; try again.
            print(f"Read failed, retrying: {error}", flush=True)
            accepted, quarantined = 0, 0
        landed = accepted + quarantined
        print(
            f"Replay {args.replay_id}: {landed}/{args.expected_events} landed "
            f"(accepted {accepted}, quarantined {quarantined})",
            flush=True,
        )
        if landed >= args.expected_events:
            print("Replay is complete.")
            return
        if time.monotonic() >= deadline:
            raise SystemExit(
                f"Timed out after {args.timeout_seconds}s: "
                f"{landed}/{args.expected_events} events landed."
            )
        time.sleep(args.poll_seconds)


if __name__ == "__main__":
    main()
