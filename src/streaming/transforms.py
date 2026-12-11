"""Pure DataFrame transformations for the IoT sensor stream.

Kept free of I/O so they can be unit-tested with small batch DataFrames and
reused unchanged on local Spark and Azure Databricks.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

ACCELERATION_FIELDS = [
    "left_vz",
    "right_vz",
    "left_vx",
    "right_vx",
    "left_vy",
    "right_vy",
]

SUPPORTED_SCHEMA_VERSIONS = (1, 2)
SPEED_NEGATIVE_TOLERANCE_M_S = 0.05

ACCELERATION_SCHEMA = StructType(
    [StructField(field, DoubleType(), True) for field in ACCELERATION_FIELDS]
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
        # Schema version 2: simulated live time assigned by the replay producer.
        StructField("replay_time_unix_s", DoubleType(), True),
        StructField("replay_speed", DoubleType(), True),
    ]
)


def _seconds_to_timestamp(column):
    return F.timestamp_micros((column * F.lit(1_000_000)).cast("long"))


def select_kafka_columns(kafka_df):
    """Keep Kafka metadata and the raw JSON payload (Bronze)."""
    return kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("event_json"),
    ).withColumn("ingest_date", F.to_date("kafka_timestamp"))


def quality_reason():
    """First failed quality rule for a parsed event, or null when valid."""
    # from_json returns a struct of nulls (not null) for malformed JSON, so the
    # raw payload is checked as well.
    reason = F.when(
        F.col("event").isNull()
        | F.get_json_object(F.col("event_json"), "$").isNull(),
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
        ("event.relative_time_s", "missing_relative_time"),
        ("event.speed_m_s", "missing_speed"),
        ("event.distance_m", "missing_distance"),
    ]
    for field_path, message in required_fields:
        reason = reason.when(F.col(field_path).isNull(), F.lit(message))

    for field in ACCELERATION_FIELDS:
        value = F.col(f"event.acceleration_m_s2.{field}")
        reason = reason.when(
            value.isNull() | F.isnan(value),
            F.lit(f"missing_or_nan_acceleration_{field}"),
        )

    for field_path in (
        "event.event_time_unix_s",
        "event.relative_time_s",
        "event.speed_m_s",
        "event.distance_m",
    ):
        reason = reason.when(
            F.isnan(F.col(field_path)),
            F.lit(f"nan_{field_path.rsplit('.', 1)[-1]}"),
        )

    reason = reason.when(
        ~F.col("event.schema_version").isin(*SUPPORTED_SCHEMA_VERSIONS),
        F.lit("unsupported_schema_version"),
    )
    reason = reason.when(
        (F.col("event.schema_version") >= 2)
        & (F.col("event.replay_time_unix_s").isNull()
           | F.isnan(F.col("event.replay_time_unix_s"))),
        F.lit("missing_replay_time"),
    )
    reason = reason.when(
        F.col("event.event_time_unix_s") <= 0, F.lit("invalid_event_time")
    )
    reason = reason.when(
        F.col("event.speed_m_s") < -SPEED_NEGATIVE_TOLERANCE_M_S,
        F.lit("speed_below_negative_tolerance"),
    )
    return reason


def parse_events(bronze_df):
    return (
        bronze_df
        .withColumn("event", F.from_json(F.col("event_json"), EVENT_SCHEMA))
        .withColumn("quality_reason", quality_reason())
    )


def quarantine(parsed_df):
    """Rejected records with the rule that failed. replay_id is extracted
    straight from the JSON so quarantine rates can be measured per replay."""
    return (
        parsed_df
        .filter(F.col("quality_reason").isNotNull())
        .select(
            F.coalesce(
                F.get_json_object("event_json", "$.replay_id"), F.lit("unknown")
            ).alias("replay_id"),
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "kafka_key",
            "event_json",
            "quality_reason",
            F.current_timestamp().alias("processed_at_utc"),
            "ingest_date",
        )
    )


def clean_events(parsed_df):
    """Validated, flattened events with vibration features (Silver)."""
    accepted = parsed_df.filter(F.col("quality_reason").isNull())

    columns = [
        F.col("event.schema_version").alias("schema_version"),
        F.col("event.event_id").alias("event_id"),
        F.col("event.replay_id").alias("replay_id"),
        F.col("event.ingest_id").alias("ingest_id"),
        F.col("event.site_id").alias("site_id"),
        F.col("event.source_file").alias("source_file"),
        F.col("event.vehicle_id").alias("vehicle_id"),
        F.col("event.journey_id").alias("journey_id"),
        F.col("event.sample_index").alias("sample_index"),
        F.col("event.event_time_unix_s").alias("event_time_unix_s"),
        _seconds_to_timestamp(F.col("event.event_time_unix_s")).alias(
            "event_time_utc"
        ),
        F.col("event.relative_time_s").alias("relative_time_s"),
        _seconds_to_timestamp(F.col("event.replay_time_unix_s")).alias(
            "replay_time_utc"
        ),
        F.col("event.replay_speed").alias("replay_speed"),
    ]
    columns += [
        F.col(f"event.acceleration_m_s2.{field}").alias(field)
        for field in ACCELERATION_FIELDS
    ]
    columns += [
        F.col("event.speed_m_s").alias("speed_m_s_observed"),
        F.greatest(F.col("event.speed_m_s"), F.lit(0.0)).alias("speed_m_s"),
        (F.col("event.speed_m_s") < 0).alias("speed_was_clamped"),
        F.col("event.distance_m").alias("distance_m"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        "kafka_timestamp",
        # Used for end-to-end latency: kafka_timestamp (producer send time)
        # until the micro-batch that writes the record.
        F.current_timestamp().alias("processed_at_utc"),
    ]

    sum_of_squares = sum(
        [F.pow(F.col(field), 2) for field in ACCELERATION_FIELDS], F.lit(0.0)
    )
    return (
        accepted.select(*columns)
        .withColumn(
            "acceleration_rms_m_s2",
            F.sqrt(sum_of_squares / F.lit(len(ACCELERATION_FIELDS))),
        )
        .withColumn(
            "acceleration_peak_abs_m_s2",
            F.greatest(*[F.abs(F.col(field)) for field in ACCELERATION_FIELDS]),
        )
        .withColumn("event_date", F.to_date("event_time_utc"))
    )


def gold_events(clean_df):
    """Event-level KPIs (Gold)."""
    return clean_df.select(
        "event_id",
        "replay_id",
        "site_id",
        "vehicle_id",
        "journey_id",
        "sample_index",
        "event_time_utc",
        "replay_time_utc",
        "acceleration_rms_m_s2",
        "acceleration_peak_abs_m_s2",
        "speed_m_s_observed",
        "speed_m_s",
        "speed_was_clamped",
        "distance_m",
        "event_date",
    )


def live_window_kpis(clean_df, window_duration, watermark, rms_threshold):
    """Event-time windows with a late-data watermark (live Gold KPIs).

    Windows use the producer's simulated live time (``replay_time_utc``) so
    every replay of a recorded journey behaves like a new live stream and is
    not discarded as late data. The original sensor time is kept as
    ``source_start_utc``/``source_end_utc``.
    """
    return (
        clean_df
        .filter(F.col("replay_time_utc").isNotNull())
        .withWatermark("replay_time_utc", watermark)
        .groupBy(
            F.window("replay_time_utc", window_duration).alias("w"),
            "replay_id",
            "site_id",
            "vehicle_id",
            "journey_id",
        )
        .agg(
            F.count("*").alias("events_in_window"),
            F.avg("acceleration_rms_m_s2").alias("avg_acceleration_rms_m_s2"),
            F.max("acceleration_rms_m_s2").alias("max_acceleration_rms_m_s2"),
            F.stddev_samp("acceleration_rms_m_s2").alias(
                "stddev_acceleration_rms_m_s2"
            ),
            F.max("acceleration_peak_abs_m_s2").alias(
                "max_acceleration_peak_abs_m_s2"
            ),
            F.avg("speed_m_s").alias("avg_speed_m_s"),
            F.max("distance_m").alias("max_distance_m"),
            F.min("event_time_utc").alias("source_start_utc"),
            F.max("event_time_utc").alias("source_end_utc"),
        )
        .select(
            "replay_id",
            "site_id",
            "vehicle_id",
            "journey_id",
            F.col("w.start").alias("window_start_utc"),
            F.col("w.end").alias("window_end_utc"),
            "source_start_utc",
            "source_end_utc",
            "events_in_window",
            "avg_acceleration_rms_m_s2",
            "max_acceleration_rms_m_s2",
            "stddev_acceleration_rms_m_s2",
            "max_acceleration_peak_abs_m_s2",
            "avg_speed_m_s",
            "max_distance_m",
            (
                F.col("max_acceleration_rms_m_s2") > F.lit(rms_threshold)
                if rms_threshold is not None
                else F.lit(None).cast("boolean")
            ).alias("rms_threshold_exceeded"),
        )
    )
