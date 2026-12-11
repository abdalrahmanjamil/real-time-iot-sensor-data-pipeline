from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


PROJECT_DIR = Path(__file__).resolve().parents[2]
BRONZE_PATH = PROJECT_DIR / "data" / "bronze"
SILVER_PATH = PROJECT_DIR / "data" / "silver"
GOLD_PATH = PROJECT_DIR / "data" / "gold"
QUARANTINE_PATH = PROJECT_DIR / "data" / "quarantine"
CHECKPOINT_PATH = PROJECT_DIR / "checkpoints" / "spark_kafka_pipeline_v2"

ACCELERATION_FIELDS = [
    "left_vz",
    "right_vz",
    "left_vx",
    "right_vx",
    "left_vy",
    "right_vy",
]

ACCELERATION_SCHEMA = StructType(
    [
        StructField(field, DoubleType(), True)
        for field in ACCELERATION_FIELDS
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType(), True),
        StructField("event_id", StringType(), True),
        StructField("replay_id", StringType(), True),
        StructField("ingest_id", StringType(), True),
        StructField("site_id", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("vehicle_id", StringType(), True),
        StructField("journey_id", StringType(), True),
        StructField("sample_index", LongType(), True),
        StructField("event_time_unix_s", DoubleType(), True),
        StructField("relative_time_s", DoubleType(), True),
        StructField("acceleration_m_s2", ACCELERATION_SCHEMA, True),
        StructField("speed_m_s", DoubleType(), True),
        StructField("distance_m", DoubleType(), True),
    ]
)

spark = (
    SparkSession.builder
    .appName("IoTSensorLocalPipeline")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def make_quality_reason():
    reason = F.when(
        F.col("event").isNull(),
        F.lit("invalid_json_or_schema"),
    )

    required_fields = [
        ("event.schema_version", "missing_schema_version"),
        ("event.event_id", "missing_event_id"),
        ("event.replay_id", "missing_replay_id"),
        ("event.ingest_id", "missing_ingest_id"),
        ("event.site_id", "missing_site_id"),
        ("event.source_file", "missing_source_file"),
        ("event.vehicle_id", "missing_vehicle_id"),
        ("event.journey_id", "missing_journey_id"),
        ("event.sample_index", "missing_sample_index"),
        ("event.event_time_unix_s", "missing_event_time"),
        ("event.speed_m_s", "missing_speed"),
        ("event.distance_m", "missing_distance"),
    ]

    for field_path, message in required_fields:
        reason = reason.when(
            F.col(field_path).isNull(),
            F.lit(message),
        )

    for field in ACCELERATION_FIELDS:
        field_path = f"event.acceleration_m_s2.{field}"
        reason = reason.when(
            F.col(field_path).isNull() | F.isnan(F.col(field_path)),
            F.lit(f"missing_or_nan_acceleration_{field}"),
        )

    reason = reason.when(
        F.isnan(F.col("event.event_time_unix_s"))
        | F.isnan(F.col("event.speed_m_s"))
        | F.isnan(F.col("event.distance_m")),
        F.lit("nan_numeric_value"),
    )

    reason = reason.when(
        F.col("event.schema_version") != 1,
        F.lit("unsupported_schema_version"),
    )

    reason = reason.when(
        F.col("event.event_time_unix_s") <= 0,
        F.lit("invalid_event_time"),
    )

    reason = reason.when(
        F.col("event.speed_m_s") < 0,
        F.lit("negative_speed"),
    )

    return reason


def save_batch(df, base_path: Path, batch_id: int):
    output_path = base_path / f"batch_id={batch_id}"

    (
        df.drop("batch_id")
        .write
        .mode("overwrite")
        .parquet(str(output_path))
    )


def process_batch(batch_df, batch_id: int):
    cached_batch = batch_df.persist()

    try:
        total_count = cached_batch.count()

        if total_count == 0:
            return

        raw = cached_batch.select(
            F.lit(batch_id).cast("long").alias("batch_id"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("event_json"),
        )

        # Bronze: save each Kafka message before validation.
        save_batch(raw, BRONZE_PATH, batch_id)

        parsed = (
            raw
            .withColumn(
                "event",
                F.from_json(F.col("event_json"), EVENT_SCHEMA),
            )
            .withColumn("quality_reason", make_quality_reason())
        )

        rejected = parsed.filter(F.col("quality_reason").isNotNull())
        accepted = parsed.filter(F.col("quality_reason").isNull())

        rejected_count = rejected.count()
        accepted_count = accepted.count()

        # Quarantine: save rejected records and their reasons.
        if rejected_count > 0:
            quarantine = rejected.select(
                "batch_id",
                "topic",
                "partition",
                "offset",
                "kafka_timestamp",
                "kafka_key",
                "event_json",
                "quality_reason",
            )
            save_batch(quarantine, QUARANTINE_PATH, batch_id)

        if accepted_count > 0:
            event_time_us = (
                F.col("event.event_time_unix_s") * F.lit(1_000_000)
            ).cast("long")

            # Silver: validated records with flattened sensor fields.
            flat_columns = [
                F.col("batch_id"),
                F.col("event.schema_version").alias("schema_version"),
                F.col("event.event_id").alias("event_id"),
                F.col("event.replay_id").alias("replay_id"),
                F.col("event.ingest_id").alias("ingest_id"),
                F.col("event.site_id").alias("site_id"),
                F.col("event.source_file").alias("source_file"),
                F.col("event.vehicle_id").alias("vehicle_id"),
                F.col("event.journey_id").alias("journey_id"),
                F.col("event.sample_index").alias("sample_index"),
                F.col("event.event_time_unix_s").alias(
                    "event_time_unix_s"
                ),
                F.timestamp_micros(event_time_us).alias("event_time_utc"),
                F.col("event.relative_time_s").alias("relative_time_s"),
            ]

            for field in ACCELERATION_FIELDS:
                flat_columns.append(
                    F.col(
                        f"event.acceleration_m_s2.{field}"
                    ).alias(field)
                )

            flat_columns.extend(
                [
                    F.col("event.speed_m_s").alias("speed_m_s"),
                    F.col("event.distance_m").alias("distance_m"),
                ]
            )

            clean_base = accepted.select(*flat_columns)

            sum_of_squares = sum(
                [
                    F.pow(F.col(field), 2)
                    for field in ACCELERATION_FIELDS
                ],
                F.lit(0.0),
            )

            acceleration_rms = F.sqrt(
                sum_of_squares / F.lit(len(ACCELERATION_FIELDS))
            )

            acceleration_peak = F.greatest(
                *[
                    F.abs(F.col(field))
                    for field in ACCELERATION_FIELDS
                ]
            )

            clean = (
                clean_base
                .withColumn(
                    "acceleration_rms_m_s2",
                    acceleration_rms,
                )
                .withColumn(
                    "acceleration_peak_abs_m_s2",
                    acceleration_peak,
                )
            )

            save_batch(clean, SILVER_PATH, batch_id)

            # Gold: KPIs for each journey in this Spark batch.
            kpis = clean.groupBy(
                "batch_id",
                "replay_id",
                "site_id",
                "vehicle_id",
                "journey_id",
            ).agg(
                F.count("*").alias("events_in_batch"),
                F.avg("acceleration_rms_m_s2").alias(
                    "avg_acceleration_rms_m_s2"
                ),
                F.max("acceleration_rms_m_s2").alias(
                    "max_acceleration_rms_m_s2"
                ),
                F.max("acceleration_peak_abs_m_s2").alias(
                    "max_acceleration_peak_abs_m_s2"
                ),
                F.avg("speed_m_s").alias("avg_speed_m_s"),
                F.max("speed_m_s").alias("max_speed_m_s"),
                F.min("distance_m").alias("min_distance_m"),
                F.max("distance_m").alias("max_distance_m"),
                F.min("sample_index").alias("first_sample_index"),
                F.max("sample_index").alias("last_sample_index"),
            )

            save_batch(kpis, GOLD_PATH, batch_id)

        print(
            f"batch_id={batch_id} | "
            f"raw={total_count} | "
            f"accepted={accepted_count} | "
            f"quarantined={rejected_count}"
        )

    finally:
        cached_batch.unpersist()


kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "sensor.raw")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "100")
    .load()
)

query = (
    kafka_stream.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", str(CHECKPOINT_PATH))
    .trigger(processingTime="5 seconds")
    .start()
)

print("Spark local pipeline is running.")
print("Waiting for new Kafka events...")
print(f"Output folder: {PROJECT_DIR / 'data'}")

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping Spark pipeline...")
finally:
    query.stop()
    spark.stop()