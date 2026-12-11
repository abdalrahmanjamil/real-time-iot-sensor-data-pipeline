from pathlib import Path
from pyspark.sql import SparkSession, functions as F

root = Path(__file__).resolve().parents[2] / "data" / "native" / "bronze"
spark = SparkSession.builder.appName("InspectKafkaPartitions").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.parquet(str(root))
df.groupBy("partition").agg(
    F.count("*").alias("rows"),
    F.countDistinct("offset").alias("distinct_offsets"),
    F.min("offset").alias("first_offset"),
    F.max("offset").alias("last_offset"),
).orderBy("partition").show(50, truncate=False)
print("Distinct (partition, offset) coordinates:")
df.select("partition", "offset").distinct().count()
spark.stop()