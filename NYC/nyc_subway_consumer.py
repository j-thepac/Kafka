from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pathlib import Path

KAFKA_BOOTSTRAP = "34.130.174.118:9091"
KAFKA_TOPIC = "subway"

CHECKPOINT_PATH = str(
    Path.cwd() / "checkpoints" / "nyc_subway"
)

spark=SparkSession.builder.appName("NYCSubwayConsumer")\
    .config("spark.jars.packages","org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")\
    .getOrCreate()

# Read Kafka stream
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

# Kafka bytes -> readable strings
stream_df = kafka_df.select(
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("value"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp")
)

# Continuously print incoming NYC Subway events
query = (
    stream_df
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()