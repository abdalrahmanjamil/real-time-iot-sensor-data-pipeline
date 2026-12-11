import sys

from pyspark.sql import SparkSession


KAFKA_CONNECTOR = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
)

spark = (
    SparkSession.builder
    .appName("IoTSensorKafkaPreview")
    .master("local[*]")
    .config("spark.jars.packages", KAFKA_CONNECTOR)
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "sensor.raw")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "100")
    .load()
)

events = kafka_stream.selectExpr(
    "CAST(key AS STRING) AS journey_key",
    "CAST(value AS STRING) AS event_json",
)

query = (
    events.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 5)
    .trigger(processingTime="5 seconds")
    .start()
)

print("Spark is reading from Kafka. Press Ctrl+C after the events appear.")

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping Spark...")
finally:
    query.stop()
    spark.stop()