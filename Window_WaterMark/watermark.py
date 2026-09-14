from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pathlib import Path
import os 
from pyspark.sql.types import *
spark=SparkSession.builder.appName("WaterMark")\
.config("spark.sql.shuffle.partitions", "10")\
.config("spark.jars.packages","org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")\
.getOrCreate()

df=spark.readStream.format("kafka")\
    .option("kafka.bootstrap.servers",os.environ["AIVEN_KAFKA_BOOTSTRAP"])\
    .option("subscribe","veg_prices")\
    .option("startingOffsets", "earliest") \
    .option("kafka.security.protocol","SASL_SSL")\
    .option("kafka.sasl.mechanism","PLAIN")\
    .option("kafka.sasl.jaas.config",f"org.apache.kafka.common.security.plain.PlainLoginModule required username='{os.environ['AIVEN_KAFKA_USN']}' password='{os.environ['AIVEN_KAFKA_PASS']}';")\
    .option("kafka.ssl.truststore.location",str(Path(__file__).resolve().parent / "ca.pem") )\
    .option("kafka.ssl.truststore.type","PEM")\
    .load()

schema=StructType([
    StructField("name",StringType(),True),
    StructField("price",IntegerType(),True),
    StructField("ts",TimestampType(),True)
])

df = (df
    .selectExpr("CAST(value AS STRING) AS data")
    .withColumn("parsed_data", F.from_json(F.col("data"), schema))
    .select("parsed_data.*")
    .withWatermark("ts", "30 seconds")
    .groupBy(F.window("ts", "1 minutes"),F.col("name"))
    .agg(F.sum("price").alias("count"))
)

df.writeStream.format("console").outputMode("update").start().awaitTermination()