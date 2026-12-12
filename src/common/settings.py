"""Runtime settings shared by the streaming and batch Spark jobs.

The same code runs in two places:

* Local Docker (default): Kafka in Docker, Parquet files under ``data/lakehouse``.
* Azure: Azure Event Hubs (Kafka endpoint), Azure Databricks, and Delta Lake
  tables on ADLS Gen2 (``abfss://...``).

Everything that differs between the two is read from environment variables
(or Spark job parameters on Databricks) so no code change is needed.
"""

import os
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[2]


def _env(name, default=None):
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def running_on_databricks():
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------
# Local default keeps generated data inside the project's ignored data/ folder.
# Azure example: abfss://lake@<storage-account>.dfs.core.windows.net
LAKE_ROOT = _env("LAKE_ROOT", str(PROJECT_DIR / "data" / "lakehouse"))
CHECKPOINT_ROOT = _env(
    "CHECKPOINT_ROOT", str(PROJECT_DIR / "checkpoints" / "lakehouse")
)
# parquet locally (read by DuckDB/Superset); delta on Azure (read by Synapse).
TABLE_FORMAT = _env("TABLE_FORMAT", "delta" if running_on_databricks() else "parquet")

TABLES = {
    "bronze": "bronze/sensor_raw",
    "silver": "silver/sensor_events",
    "quarantine": "quarantine/sensor_events",
    "gold_events": "gold/sensor_events",
    "gold_live_windows": "gold/live_window_kpis",
    "gold_windowed": "gold/windowed_kpis",
    "gold_anomaly_windows": "gold/anomaly_windows",
    "gold_anomaly_segments": "gold/anomaly_segments",
    "gold_replay_metrics": "gold/replay_metrics",
}


def table_path(name):
    return f"{LAKE_ROOT.rstrip('/')}/{TABLES[name]}"


def checkpoint_path(name):
    return f"{CHECKPOINT_ROOT.rstrip('/')}/{TABLES[name]}"


# ---------------------------------------------------------------------------
# Kafka / Azure Event Hubs
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = _env("KAFKA_TOPIC", "sensor.raw")
# PLAINTEXT for local Docker Kafka, SASL_SSL for Azure Event Hubs.
KAFKA_SECURITY_PROTOCOL = _env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
KAFKA_CONSUMER_GROUP = _env("KAFKA_CONSUMER_GROUP", "spark-lakehouse")
MAX_OFFSETS_PER_TRIGGER = _env("MAX_OFFSETS_PER_TRIGGER", "10000")
STARTING_OFFSETS = _env("STARTING_OFFSETS", "earliest")

# Streaming trigger: "processing" (continuous micro-batches) or "available_now"
# (process everything already in the topic, then stop: cheapest on Azure).
STREAM_TRIGGER = _env("STREAM_TRIGGER", "processing")
STREAM_TRIGGER_INTERVAL = _env("STREAM_TRIGGER_INTERVAL", "1 second")

# Event-time handling for the live window stream.
LIVE_WINDOW_DURATION = _env("LIVE_WINDOW_DURATION", "1 second")
LATE_DATA_WATERMARK = _env("LATE_DATA_WATERMARK", "30 seconds")

# Optional fixed threshold (m/s^2, window max RMS) for exploratory anomaly
# candidates. There is no validated default for this dataset: leave it unset
# until it is calibrated (the anomaly job prints the observed p99 to help).
_rms_threshold = _env("RMS_ALERT_THRESHOLD_M_S2")
RMS_ALERT_THRESHOLD_M_S2 = float(_rms_threshold) if _rms_threshold else None
# Robust z-score cut-off used by the batch anomaly job.
ROBUST_Z_THRESHOLD = float(_env("ROBUST_Z_THRESHOLD", "3.5"))


def _event_hubs_connection_string(spark=None):
    """Return the Event Hubs connection string from env or a Databricks secret."""
    value = _env("EVENTHUB_CONNECTION_STRING")
    if value:
        return value
    scope = _env("SECRET_SCOPE")
    key = _env("EVENTHUB_SECRET_KEY", "eventhub-listen-connection-string")
    if scope and running_on_databricks():
        from pyspark.dbutils import DBUtils  # Available only on Databricks.

        return DBUtils(spark).secrets.get(scope=scope, key=key)
    raise RuntimeError(
        "KAFKA_SECURITY_PROTOCOL=SASL_SSL requires EVENTHUB_CONNECTION_STRING "
        "or SECRET_SCOPE (Databricks secret scope backed by Azure Key Vault)."
    )


def kafka_source_options(spark=None):
    """Spark Kafka source options for local Kafka or Azure Event Hubs."""
    options = {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "subscribe": KAFKA_TOPIC,
        "startingOffsets": STARTING_OFFSETS,
        "maxOffsetsPerTrigger": MAX_OFFSETS_PER_TRIGGER,
        "failOnDataLoss": "false",
    }
    if KAFKA_SECURITY_PROTOCOL.upper() == "SASL_SSL":
        connection_string = _event_hubs_connection_string(spark)
        # Databricks ships a shaded Kafka client.
        login_module = (
            "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"
            if running_on_databricks()
            else "org.apache.kafka.common.security.plain.PlainLoginModule"
        )
        jaas = (
            f'{login_module} required username="$ConnectionString" '
            f'password="{connection_string}";'
        )
        options.update(
            {
                "kafka.security.protocol": "SASL_SSL",
                "kafka.sasl.mechanism": "PLAIN",
                "kafka.sasl.jaas.config": jaas,
                "kafka.request.timeout.ms": "60000",
                "kafka.session.timeout.ms": "30000",
                # One generated group id per query (several queries sharing a
                # group id keep kicking each other out of the group).
                "groupIdPrefix": KAFKA_CONSUMER_GROUP,
            }
        )
    return options


# ---------------------------------------------------------------------------
# Spark helpers
# ---------------------------------------------------------------------------
def build_spark(app_name):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Keep partition values such as journey_id=0000 as strings.
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    )
    if not running_on_databricks():
        builder = builder.config("spark.sql.shuffle.partitions", "2")
        # Spark on a VM (no Databricks): extra jars, Delta Lake and ADLS access.
        packages = _env("SPARK_PACKAGES")
        if packages:
            builder = builder.config("spark.jars.packages", packages)
        if TABLE_FORMAT == "delta":
            builder = (
                builder
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config(
                    "spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog",
                )
            )
        account, key = _env("AZURE_STORAGE_ACCOUNT"), _env("AZURE_STORAGE_KEY")
        if account and key:
            builder = builder.config(
                f"spark.hadoop.fs.azure.account.key.{account}.dfs.core.windows.net", key
            )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_table(spark, name):
    path = table_path(name)
    if TABLE_FORMAT == "delta":
        return spark.read.format("delta").load(path)
    return spark.read.option("mergeSchema", "true").parquet(path)


def table_exists(spark, name):
    """True when the table has been written at least once."""
    try:
        read_table(spark, name).limit(0).collect()
        return True
    except Exception as error:  # AnalysisException: path or Delta log missing.
        if "PATH_NOT_FOUND" in str(error) or "not a Delta table" in str(error) \
                or "DELTA_" in str(error) or "Path does not exist" in str(error) \
                or "UNABLE_TO_INFER_SCHEMA" in str(error):
            return False
        raise


def write_replay_partition(df, name, partition_cols=("replay_id",)):
    """Overwrite only the replay partition(s) present in ``df``.

    Re-running the batch jobs for one replay never rewrites other replays.
    """
    path = table_path(name)
    writer = df.write.partitionBy(*partition_cols)
    if TABLE_FORMAT == "delta":
        replay_ids = [row[0] for row in df.select("replay_id").distinct().collect()]
        if not replay_ids:
            return
        quoted = ", ".join("'" + rid.replace("'", "''") + "'" for rid in replay_ids)
        (
            writer.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"replay_id IN ({quoted})")
            .save(path)
        )
    else:
        writer.mode("overwrite").parquet(path)
