from pyspark.sql import SparkSession
from pathlib import Path
from pyspark.sql.types import StructType,StructField,StringType,IntegerType,DoubleType,DateType,TimestampType
from pyspark.sql import functions as F
import os

project_root = Path(__file__).resolve().parents[1]

spark=SparkSession.builder.appName("KafkaSparkConsumer")\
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
# df= df.withColumn("data",F.col("value").cast("string"))\
# .withColumn("data",F.from_json(F.col("data"),schema=schema))\
# .withColumn("name",F.col("data.name"))\
# .withColumn("price",F.col("data.price"))

df = (df
    .selectExpr("CAST(value AS STRING) AS data")
    .withColumn("parsed_data", F.from_json(F.col("data"), schema))
    .select("parsed_data.*")
    .withWatermark("ts", "5 minutes")
    .groupBy(F.window("ts", "1 minutes"),F.col("name"))
    .agg(F.count("*").alias("count"))
)

# output_dir = Path(__file__).resolve().parent / "output_csv"
# checkpoint_dir = Path(__file__).resolve().parent / "checkpoint"
# df.select("name", "price")\
#     .writeStream\
#     .format("csv")\
#     .outputMode("append")\
#     .option("path", str(output_dir))\
#     .option("checkpointLocation", str(checkpoint_dir))\
#     .option("header", "true")\
#     .start()\
#     .awaitTermination()


#----------------------verification--------------
# update , append, complete
df.writeStream.format("console")\
    .outputMode("update")\
    .option("checkpointLocation",project_root / "checkpoint")\
    .start()\
    .awaitTermination()

