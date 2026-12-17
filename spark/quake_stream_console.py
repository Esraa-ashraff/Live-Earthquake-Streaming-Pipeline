from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, from_json
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "quakes_raw"
CHECKPOINT_LOCATION = "/tmp/spark-checkpoints/quakes-console-v1"

# This schema is based on the real EMSC message inspected in Kafka.
event_properties_schema = StructType(
    [
        StructField("unid", StringType(), True),
        StructField("time", StringType(), True),
        StructField("lastupdate", StringType(), True),
        StructField("flynn_region", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("depth", DoubleType(), True),
        StructField("mag", DoubleType(), True),
        StructField("magtype", StringType(), True),
    ]
)

feature_schema = StructType(
    [
        StructField("id", StringType(), True),
        StructField("properties", event_properties_schema, True),
    ]
)

feed_schema = StructType(
    [
        StructField("type", StringType(), True),
        StructField("features", ArrayType(feature_schema), True),
    ]
)

spark = (
    SparkSession.builder.appName("EMSC-Earthquake-Kafka-Console-Check")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Spark has its own Kafka consumer group. It does not take messages away
# from the separate Flume consumer that archives the topic to HDFS.
raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("kafka.group.id", "spark-quakes-console-v1")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_feed = raw_stream.select(
    from_json(col("value").cast("string"), feed_schema).alias("feed"),
    col("timestamp").alias("kafka_message_time"),
    col("offset").alias("kafka_offset"),
)

quake_events = (
    parsed_feed.select(
        explode(col("feed.features")).alias("feature"),
        col("kafka_message_time"),
        col("kafka_offset"),
    )
    .select(
        col("feature.properties.unid").alias("event_id"),
        col("feature.properties.time").alias("event_time_utc"),
        col("feature.properties.flynn_region").alias("region"),
        col("feature.properties.mag").alias("magnitude"),
        col("feature.properties.magtype").alias("magnitude_type"),
        col("feature.properties.lat").alias("latitude"),
        col("feature.properties.lon").alias("longitude"),
        col("feature.properties.depth").alias("depth_km"),
        col("kafka_message_time"),
        col("kafka_offset"),
    )
    .filter(col("event_id").isNotNull())
)

query = (
    quake_events.writeStream.outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option("numRows", 20)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(processingTime="15 seconds")
    .start()
)

print("Spark is reading live EMSC events from Kafka topic quakes_raw.")
print("The console may show repeated event_id values because the feed is polled repeatedly.")
query.awaitTermination()
