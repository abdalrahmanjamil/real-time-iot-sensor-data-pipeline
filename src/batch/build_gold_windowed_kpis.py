"""Silver -> Gold windowed KPIs on the original sensor time (1-second windows).

Only the replay(s) being processed are rewritten, so earlier replays are kept.
Duplicate deliveries (Kafka at-least-once) are removed by ``ingest_id``.

Usage:
  python src/batch/build_gold_windowed_kpis.py [--replay-id ID] [--window "1 second"]
"""

import argparse

import _bootstrap  # noqa: F401
from pyspark.sql import functions as F

from src.common import settings


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay-id", default=None, help="Process one replay only.")
    parser.add_argument("--window", default="1 second")
    return parser.parse_args(argv)


def windowed_kpis(silver, window):
    return (
        silver
        .dropDuplicates(["ingest_id"])
        .groupBy(
            "replay_id",
            "site_id",
            "vehicle_id",
            "journey_id",
            F.window(F.col("event_time_utc"), window).alias("event_window"),
        )
        .agg(
            F.count("*").alias("events_in_window"),
            F.avg("acceleration_rms_m_s2").alias("avg_acceleration_rms_m_s2"),
            F.max("acceleration_rms_m_s2").alias("max_acceleration_rms_m_s2"),
            F.max("acceleration_peak_abs_m_s2").alias(
                "max_acceleration_peak_abs_m_s2"
            ),
            F.stddev_samp("acceleration_rms_m_s2").alias(
                "stddev_acceleration_rms_m_s2"
            ),
            F.avg("speed_m_s").alias("avg_speed_m_s"),
            F.max("speed_m_s").alias("max_speed_m_s"),
            F.min("distance_m").alias("min_distance_m"),
            F.max("distance_m").alias("max_distance_m"),
            F.min("sample_index").alias("first_sample_index"),
            F.max("sample_index").alias("last_sample_index"),
            F.sum(F.col("speed_was_clamped").cast("long")).alias(
                "clamped_speed_samples"
            ),
        )
        .select(
            "replay_id",
            "site_id",
            "vehicle_id",
            "journey_id",
            F.col("event_window.start").alias("window_start_utc"),
            F.col("event_window.end").alias("window_end_utc"),
            "events_in_window",
            "avg_acceleration_rms_m_s2",
            "max_acceleration_rms_m_s2",
            "max_acceleration_peak_abs_m_s2",
            "stddev_acceleration_rms_m_s2",
            "avg_speed_m_s",
            "max_speed_m_s",
            "min_distance_m",
            "max_distance_m",
            "first_sample_index",
            "last_sample_index",
            "clamped_speed_samples",
        )
    )


def main(argv=None):
    args = parse_args(argv)
    spark = settings.build_spark("BuildIoTWindowedJourneyKPIs")

    silver = settings.read_table(spark, "silver")
    if args.replay_id:
        silver = silver.filter(F.col("replay_id") == args.replay_id)

    result = windowed_kpis(silver, args.window).persist()
    rows = result.count()
    if rows == 0:
        raise SystemExit(f"No Silver events found for replay {args.replay_id!r}.")

    settings.write_replay_partition(result, "gold_windowed")
    print(f"Gold windowed output: {settings.table_path('gold_windowed')}")
    print(f"Replay: {args.replay_id or 'all'} | one-second KPI rows: {rows}")
    result.unpersist()


if __name__ == "__main__":
    main()
