from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, to_timestamp, struct, to_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
import os

# Windows terminal encoding fix
os.environ['PYTHONIOENCODING'] = 'utf-8'

# Spark Session Initialize
spark = SparkSession.builder \
    .appName("CryptoRealTimeFinal") \
    .config("spark.sql.streaming.checkpointLocation", "checkpoints/spark_stats") \
    .getOrCreate()

# Sirf zaroori Warnings dikhayein
spark.sparkContext.setLogLevel("WARN")

# Schema setup
schema = StructType([
    StructField("symbol", StringType()),
    StructField("price", StringType()),
    StructField("event_timestamp", DoubleType())
])

print("\n" + "="*50)
print("ALERT: Spark is connecting to Kafka...")
print("="*50)

# 1. Kafka se Raw Data Read karna (raw_api_events topic)
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "raw_api_events") \
    .option("startingOffsets", "earliest") \
    .load()

# 2. Parsing and Formatting
parsed_df = raw_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", to_timestamp(col("event_timestamp"))) \
    .withColumn("price", col("price").cast(DoubleType()))

# 3. Calculation: 5 min window with 1 min slide
windowed_avg = parsed_df \
    .withWatermark("timestamp", "2 minutes") \
    .groupBy(window(col("timestamp"), "5 minutes", "1 minute"), col("symbol")) \
    .agg({"price": "avg"}) \
    .select(
        to_json(struct(
            col("window.end").cast("string").alias("time"),
            col("avg(price)").alias("average_price"),
            col("symbol")
        )).alias("value")
    )

print("\nALERT: Connection Successful! Streaming and Calculations are LIVE.")
print("Sending aggregated data to Kafka topic: aggregated_events...\n")

# --- OUTPUT SECTION ---

# A. Dashboard ke liye Kafka Sink (AB ENABLED HAI)
query_kafka = windowed_avg.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "aggregated_events") \
    .option("checkpointLocation", "checkpoints/kafka_sink") \
    .outputMode("update") \
    .start()

# B. Console Sink (Terminal par dekhne ke liye)
query_console = windowed_avg.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

# Dono streams ko chalne dein
spark.streams.awaitAnyTermination()