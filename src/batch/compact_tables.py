"""Compact the streaming tables (many small files from 1-second micro-batches).

Delta (Azure): OPTIMIZE with Z-ORDER on the time column, so Synapse and
Spark scan fewer, larger files. Parquet (local): skipped, because rewriting a
Structured Streaming file sink outside Spark's commit log is unsafe.

Usage:
  python src/batch/compact_tables.py [--vacuum-hours 168]
"""

import argparse

import _bootstrap  # noqa: F401

from src.common import settings

TABLES = {
    "silver": "event_time_utc",
    "gold_events": "event_time_utc",
    "gold_live_windows": "window_start_utc",
    "bronze": "kafka_timestamp",
    "quarantine": "kafka_timestamp",
}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--vacuum-hours",
        type=int,
        default=0,
        help="Also VACUUM files older than this many hours (0 = no vacuum).",
    )
    args = parser.parse_args(argv)

    if settings.TABLE_FORMAT != "delta":
        print("Local Parquet mode: compaction skipped (Delta only).")
        return

    spark = settings.build_spark("CompactIoTLakehouseTables")
    for name, zorder_column in TABLES.items():
        if not settings.table_exists(spark, name):
            print(f"Skip {name}: table does not exist yet.")
            continue
        path = settings.table_path(name)
        spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY ({zorder_column})").show(
            truncate=False
        )
        if args.vacuum_hours:
            spark.sql(f"VACUUM delta.`{path}` RETAIN {args.vacuum_hours} HOURS")
        print(f"Compacted {name}")


if __name__ == "__main__":
    main()
