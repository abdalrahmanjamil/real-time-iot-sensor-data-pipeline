"""Kafka / Azure Event Hubs -> Spark Structured Streaming -> Medallion tables.

Streams started:
  bronze      raw Kafka records (append-only landing)
  silver      validated and cleaned events
  gold        event-level KPIs
  live        1-second event-time windows with a late-data watermark and an
              exploratory RMS threshold flag
  quarantine  rejected records with the failed rule

Local Docker:  Parquet under data/lakehouse (see src/common/settings.py).
Azure:         Delta tables on ADLS Gen2, run as a Databricks job.
"""

import sys
from pathlib import Path

try:
    PROJECT_DIR = Path(__file__).resolve().parents[2]
except NameError:  # Some notebook runners do not define __file__.
    PROJECT_DIR = Path.cwd()
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from src.common import settings  # noqa: E402
from src.streaming import transforms  # noqa: E402


def start_query(dataframe, name, partition_cols, output_mode="append"):
    writer = (
        dataframe.writeStream
        .queryName(f"iot_{name}")
        .format(settings.TABLE_FORMAT)
        .outputMode(output_mode)
        .option("path", settings.table_path(name))
        .option("checkpointLocation", settings.checkpoint_path(name))
        .partitionBy(*partition_cols)
    )
    if settings.STREAM_TRIGGER == "available_now":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=settings.STREAM_TRIGGER_INTERVAL)
    return writer.start()


def build_streams(kafka_df):
    """Return {table_name: (dataframe, partition_columns)} for a Kafka DataFrame."""
    bronze = transforms.select_kafka_columns(kafka_df)
    parsed = transforms.parse_events(bronze)
    clean = transforms.clean_events(parsed)
    return {
        "bronze": (bronze, ("ingest_date",)),
        "silver": (clean, ("site_id", "vehicle_id", "journey_id", "event_date")),
        "gold_events": (
            transforms.gold_events(clean),
            ("site_id", "vehicle_id", "journey_id", "event_date"),
        ),
        "gold_live_windows": (
            transforms.live_window_kpis(
                clean,
                settings.LIVE_WINDOW_DURATION,
                settings.LATE_DATA_WATERMARK,
                settings.RMS_ALERT_THRESHOLD_M_S2,
            ),
            ("site_id", "replay_id"),
        ),
        "quarantine": (transforms.quarantine(parsed), ("ingest_date",)),
    }


def main():
    spark = settings.build_spark("IoTSensorLakehouseStreaming")
    kafka_df = (
        spark.readStream
        .format("kafka")
        .options(**settings.kafka_source_options(spark))
        .load()
    )

    queries = []
    try:
        for name, (dataframe, partition_cols) in build_streams(kafka_df).items():
            queries.append(start_query(dataframe, name, partition_cols))

        print("Spark native pipeline is running.", flush=True)
        print(f"Kafka bootstrap: {settings.KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Kafka topic: {settings.KAFKA_TOPIC}")
        print(f"Security protocol: {settings.KAFKA_SECURITY_PROTOCOL}")
        print(f"Lake root: {settings.LAKE_ROOT} ({settings.TABLE_FORMAT})")
        print(f"Trigger: {settings.STREAM_TRIGGER}")
        print("Streams: " + ", ".join(query.name for query in queries))

        if settings.STREAM_TRIGGER == "available_now":
            for query in queries:
                query.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping Spark pipeline...")
    finally:
        for query in queries:
            if query.isActive:
                query.stop()


if __name__ == "__main__":
    main()
