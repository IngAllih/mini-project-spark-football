from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum, split, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder \
    .appName("SoccerStreamingAnalytics") \
    .getOrCreate()

# Define the schema to match your Producer's JSON
schema = StructType([
    StructField("date", StringType(), True),
    StructField("season", StringType(), True),
    StructField("home_team", StringType(), True),
    StructField("away_team", StringType(), True),
    StructField("home_goals", IntegerType(), True),
    StructField("away_goals", IntegerType(), True)
])

# read from Kafka
raw_stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "soccer-matches") \
    .option("startingOffsets", "latest") \
    .load()

# Parse JSON and clean schema
parsed_df = raw_stream_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# Convert date string to timestamp for windowing
timestamped_df = parsed_df.withColumn(
    "event_time", 
    to_timestamp(col("date"), "dd.MM.yyyy")
)

# Aggregation: Total Goals by Team using Windowing
home_stats = timestamped_df.groupBy(
    window(col("event_time"), "10 days"), 
    col("home_team").alias("team")
).agg(sum("home_goals").alias("goals"))

away_stats = timestamped_df.groupBy(
    window(col("event_time"), "10 days"), 
    col("away_team").alias("team")
).agg(sum("away_goals").alias("goals"))

# Combine home and away goals
total_goals_by_team = home_stats.union(away_stats) \
    .groupBy("window", "team") \
    .sum("goals") \
    .withColumnRenamed("sum(goals)", "total_goals")

# Apply Watermarking
windowed_df = timestamped_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "10 days"), 
        col("home_team").alias("team")
    ).agg(sum("home_goals").alias("total_goals"))

query = windowed_df.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "/workspace/data/output/streaming/team_stats.parquet") \
    .option("checkpointLocation", "/workspace/data/output/checkpoints/soccer_analytics") \
    .start()

console_query = windowed_df.writeStream \
    .outputMode("update") \
    .format("console") \
    .start()

query.awaitTermination()