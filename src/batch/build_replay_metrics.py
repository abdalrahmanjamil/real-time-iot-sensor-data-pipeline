"""Per-replay evaluation metrics (proposal "Evaluation plan").

For each replay_id:
  * accepted / quarantined / duplicate events and quarantine rate
  * completeness against the number of events the producer reported
  * ingest throughput (events per second, from Kafka timestamps)
  * end-to-end latency p50 / p95 / max in seconds: producer send time
    (kafka_timestamp) -> Spark micro-batch that wrote the Silver record
  * replay speed, source journey duration, anomaly candidate counts

Usage:
  python src/batch/build_replay_metrics.py --replay-id ID [--expected-events N]
"""

import argparse
import json

import _bootstrap  # noqa: F401
from pyspark.sql import functions as F

from src.common import settings


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay-id", default=None)
    parser.add_argument("--expected-events", type=int, default=None)
    return parser.parse_args(argv)


def _filter(df, replay_id):
    return df.filter(F.col("replay_id") == replay_id) if replay_id else df


def replay_metrics(silver, quarantine, segments, expected_events=None):
    latency_s = (
        F.col("processed_at_utc").cast("double")
        - F.col("kafka_timestamp").cast("double")
    )
    accepted = silver.groupBy("replay_id").agg(
        F.count("*").alias("silver_rows"),
        F.countDistinct("ingest_id").alias("accepted_events"),
        F.first("site_id", ignorenulls=True).alias("site_id"),
        F.first("vehicle_id", ignorenulls=True).alias("vehicle_id"),
        F.first("journey_id", ignorenulls=True).alias("journey_id"),
        F.first("replay_speed", ignorenulls=True).alias("replay_speed"),
        F.min("kafka_timestamp").alias("first_ingest_utc"),
        F.max("kafka_timestamp").alias("last_ingest_utc"),
        F.max("processed_at_utc").alias("last_processed_utc"),
        (
            F.max("event_time_unix_s") - F.min("event_time_unix_s")
        ).alias("source_duration_s"),
        F.percentile_approx(latency_s, 0.5, 10000).alias("latency_p50_s"),
        F.percentile_approx(latency_s, 0.95, 10000).alias("latency_p95_s"),
        F.max(latency_s).alias("latency_max_s"),
        F.sum(F.col("speed_was_clamped").cast("long")).alias("clamped_speed_events"),
    )
    rejected = quarantine.groupBy("replay_id").agg(
        F.count("*").alias("quarantined_events")
    )
    anomalies = segments.groupBy("replay_id").agg(
        F.count("*").alias("anomaly_segments"),
        F.sum("candidate_windows").alias("anomaly_candidate_windows"),
    ) if segments is not None else None

    metrics = accepted.join(rejected, "replay_id", "full_outer")
    if anomalies is not None:
        metrics = metrics.join(anomalies, "replay_id", "left")
    else:
        metrics = (
            metrics.withColumn("anomaly_segments", F.lit(None).cast("long"))
            .withColumn("anomaly_candidate_windows", F.lit(None).cast("long"))
        )

    ingest_span = (
        F.col("last_ingest_utc").cast("double") - F.col("first_ingest_utc").cast("double")
    )
    total = F.coalesce("accepted_events", F.lit(0)) + F.coalesce(
        "quarantined_events", F.lit(0)
    )
    return (
        metrics
        .fillna(0, ["silver_rows", "accepted_events", "quarantined_events"])
        .fillna(0, ["anomaly_segments", "anomaly_candidate_windows"])
        .withColumn("duplicate_events", F.col("silver_rows") - F.col("accepted_events"))
        .withColumn("received_events", total)
        .withColumn(
            "quarantine_rate",
            F.when(total > 0, F.col("quarantined_events") / total),
        )
        .withColumn("ingest_duration_s", ingest_span)
        .withColumn(
            "events_per_second",
            F.when(ingest_span > 0, F.col("accepted_events") / ingest_span),
        )
        .withColumn(
            "expected_events",
            F.lit(expected_events).cast("long"),
        )
        .withColumn(
            "completeness",
            F.when(
                F.col("expected_events") > 0,
                F.col("received_events") / F.col("expected_events"),
            ),
        )
        .withColumn("measured_at_utc", F.current_timestamp())
        .drop("silver_rows")
    )


def main(argv=None):
    args = parse_args(argv)
    spark = settings.build_spark("BuildIoTReplayMetrics")

    silver = _filter(settings.read_table(spark, "silver"), args.replay_id)
    quarantine = (
        _filter(settings.read_table(spark, "quarantine"), args.replay_id)
        if settings.table_exists(spark, "quarantine")
        else spark.createDataFrame([], "replay_id string")
    )
    segments = (
        _filter(settings.read_table(spark, "gold_anomaly_segments"), args.replay_id)
        if settings.table_exists(spark, "gold_anomaly_segments")
        else None
    )

    metrics = replay_metrics(silver, quarantine, segments, args.expected_events).persist()
    if metrics.count() == 0:
        raise SystemExit(f"No events found for replay {args.replay_id!r}.")

    settings.write_replay_partition(metrics, "gold_replay_metrics")
    for row in metrics.collect():
        print(json.dumps(row.asDict(), default=str, sort_keys=True))
    metrics.unpersist()


if __name__ == "__main__":
    main()
