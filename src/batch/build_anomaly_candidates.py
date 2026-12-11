"""Gold windowed KPIs -> exploratory anomaly candidates.

Two rules mark a one-second window as a candidate:

* threshold:      window max RMS > RMS_ALERT_THRESHOLD_M_S2 (optional; only
                  when a calibrated value is given)
* robust z-score: |0.6745 * (x - median) / MAD| >= ROBUST_Z_THRESHOLD, where x is
                  the window average RMS and median/MAD are computed per journey
                  replay (robust to the outliers we are looking for).

Consecutive candidate windows are merged into segments for review.

These are exploratory indicators for review, NOT certified track defects: the
OnboardEU data has no confirmed defect label for every row.

Usage:
  python src/batch/build_anomaly_candidates.py [--replay-id ID]
         [--z-threshold 3.5] [--rms-threshold M_S2] [--max-gap-seconds 1]
"""

import argparse

import _bootstrap  # noqa: F401
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common import settings

JOURNEY_KEYS = ["replay_id", "site_id", "vehicle_id", "journey_id"]
MAD_TO_SIGMA = 0.6745


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay-id", default=None)
    parser.add_argument("--z-threshold", type=float, default=settings.ROBUST_Z_THRESHOLD)
    parser.add_argument(
        "--rms-threshold",
        type=float,
        default=settings.RMS_ALERT_THRESHOLD_M_S2,
        help="Optional calibrated max-RMS threshold in m/s2 (off when omitted).",
    )
    parser.add_argument(
        "--max-gap-seconds",
        type=float,
        default=1.0,
        help="Candidate windows closer than this belong to the same segment.",
    )
    return parser.parse_args(argv)


def score_windows(windowed, z_threshold, rms_threshold):
    medians = windowed.groupBy(*JOURNEY_KEYS).agg(
        F.percentile_approx("avg_acceleration_rms_m_s2", 0.5, 10000).alias(
            "median_rms"
        )
    )
    with_median = windowed.join(medians, JOURNEY_KEYS)
    mads = with_median.groupBy(*JOURNEY_KEYS).agg(
        F.percentile_approx(
            F.abs(F.col("avg_acceleration_rms_m_s2") - F.col("median_rms")),
            0.5,
            10000,
        ).alias("mad_rms")
    )
    scored = with_median.join(mads, JOURNEY_KEYS).withColumn(
        "robust_z_score",
        F.when(
            F.col("mad_rms") > 0,
            F.lit(MAD_TO_SIGMA)
            * (F.col("avg_acceleration_rms_m_s2") - F.col("median_rms"))
            / F.col("mad_rms"),
        ),
    )
    return (
        scored
        .withColumn(
            "rule_threshold",
            F.col("max_acceleration_rms_m_s2") > F.lit(rms_threshold)
            if rms_threshold is not None
            else F.lit(False),
        )
        .withColumn(
            "rule_robust_z",
            F.coalesce(F.abs("robust_z_score") >= F.lit(z_threshold), F.lit(False)),
        )
        .filter(F.col("rule_threshold") | F.col("rule_robust_z"))
        .withColumn(
            "candidate_rule",
            F.when(F.col("rule_threshold") & F.col("rule_robust_z"), "threshold+robust_z")
            .when(F.col("rule_threshold"), "threshold")
            .otherwise("robust_z"),
        )
    )


def build_segments(candidates, max_gap_seconds):
    order = Window.partitionBy(*JOURNEY_KEYS).orderBy("window_start_utc")
    gap = (
        F.col("window_start_utc").cast("double")
        - F.lag(F.col("window_end_utc").cast("double")).over(order)
    )
    flagged = candidates.withColumn(
        "starts_segment",
        F.when(gap.isNull() | (gap > F.lit(max_gap_seconds)), 1).otherwise(0),
    ).withColumn("segment_number", F.sum("starts_segment").over(order))

    return (
        flagged.groupBy(*JOURNEY_KEYS, "segment_number")
        .agg(
            F.min("window_start_utc").alias("segment_start_utc"),
            F.max("window_end_utc").alias("segment_end_utc"),
            F.count("*").alias("candidate_windows"),
            F.max(F.abs("robust_z_score")).alias("max_abs_robust_z_score"),
            F.max("max_acceleration_rms_m_s2").alias("max_acceleration_rms_m_s2"),
            F.max("max_acceleration_peak_abs_m_s2").alias(
                "max_acceleration_peak_abs_m_s2"
            ),
            F.avg("avg_speed_m_s").alias("avg_speed_m_s"),
            F.min("min_distance_m").alias("start_distance_m"),
            F.max("max_distance_m").alias("end_distance_m"),
            F.array_sort(F.collect_set("candidate_rule")).alias("rules"),
        )
        .withColumn(
            "duration_s",
            F.col("segment_end_utc").cast("double")
            - F.col("segment_start_utc").cast("double"),
        )
        .withColumn(
            "segment_id",
            F.concat_ws(
                ":", "replay_id", "vehicle_id", "journey_id",
                F.format_string("%05d", "segment_number"),
            ),
        )
        .withColumn("rules", F.concat_ws("+", "rules"))
        .withColumn("review_status", F.lit("unreviewed"))
        .drop("segment_number")
    )


def main(argv=None):
    args = parse_args(argv)
    spark = settings.build_spark("BuildIoTAnomalyCandidates")

    windowed = settings.read_table(spark, "gold_windowed")
    if args.replay_id:
        windowed = windowed.filter(F.col("replay_id") == args.replay_id)

    candidates = score_windows(windowed, args.z_threshold, args.rms_threshold).persist()
    segments = build_segments(candidates, args.max_gap_seconds).persist()

    window_columns = [
        *JOURNEY_KEYS,
        "window_start_utc",
        "window_end_utc",
        "avg_acceleration_rms_m_s2",
        "max_acceleration_rms_m_s2",
        "max_acceleration_peak_abs_m_s2",
        "avg_speed_m_s",
        "min_distance_m",
        "max_distance_m",
        "median_rms",
        "mad_rms",
        "robust_z_score",
        "candidate_rule",
    ]
    p99 = windowed.agg(
        F.percentile_approx("max_acceleration_rms_m_s2", 0.99, 10000)
    ).first()[0]
    print(f"Observed p99 of window max RMS: {p99} m/s2 (calibration aid)")
    n_windows = candidates.count()
    n_segments = segments.count()
    if args.replay_id and n_windows == 0:
        # Write nothing, but make the result explicit for the DAG log.
        print(f"Replay {args.replay_id}: no anomaly candidates.")
    else:
        settings.write_replay_partition(
            candidates.select(*window_columns), "gold_anomaly_windows"
        )
        settings.write_replay_partition(segments, "gold_anomaly_segments")
    print(
        f"Replay: {args.replay_id or 'all'} | candidate windows: {n_windows} | "
        f"segments: {n_segments} | |z|>={args.z_threshold}"
        + (f" or max RMS>{args.rms_threshold} m/s2" if args.rms_threshold else "")
    )
    candidates.unpersist()
    segments.unpersist()


if __name__ == "__main__":
    main()
