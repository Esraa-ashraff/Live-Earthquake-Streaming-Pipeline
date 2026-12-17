import os
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, from_json, to_timestamp, when
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "quakes_raw"
CHECKPOINT_LOCATION = "/tmp/spark-checkpoints/quakes-influx-v1"
INFLUX_URL = "http://influxdb:8086"
INFLUX_ORG = "bigdata-org"
INFLUX_BUCKET = "metrics"
INFLUX_TOKEN = os.environ.get("INFLUX_TOKEN")

if not INFLUX_TOKEN:
    raise RuntimeError("INFLUX_TOKEN is missing from the Spark container environment.")

# Schema based on the real EMSC event envelope inspected from Kafka.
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


def escape_tag(value):
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace(",", "\\,")
        .replace(" ", "\\ ")
        .replace("=", "\\=")
    )


def escape_field_string(value):
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


def magnitude_class(magnitude):
    if magnitude is None:
        return "unknown"
    if magnitude < 3:
        return "M_lt_3"
    if magnitude < 4:
        return "M_3_to_4"
    if magnitude < 5:
        return "M_4_to_5"
    if magnitude < 6:
        return "M_5_to_6"
    return "M_6_plus"


def near_egypt(latitude, longitude):
    # Rough project bounding box, not an official boundary or hazard zone.
    return latitude is not None and longitude is not None and 20 <= latitude <= 36.5 and 24 <= longitude <= 40


def event_to_line(row):
    event_id = row["event_id"]
    event_ts = row["event_ts"]
    if not event_id or event_ts is None:
        return None

    if event_ts.tzinfo is None:
        event_ts = event_ts.replace(tzinfo=timezone.utc)
    timestamp_ns = int(event_ts.timestamp() * 1_000_000_000)

    latitude = row["latitude"]
    longitude = row["longitude"]
    magnitude = row["magnitude"]
    depth = row["depth_km"]
    region = row["region"] or "Unknown"

    tags = [
        "event_id=" + escape_tag(event_id),
        "near_egypt=" + ("true" if near_egypt(latitude, longitude) else "false"),
        "mag_class=" + escape_tag(magnitude_class(magnitude)),
    ]
    fields = []
    if magnitude is not None:
        fields.append("magnitude=" + repr(float(magnitude)))
    if depth is not None:
        fields.append("depth_km=" + repr(float(depth)))
    if latitude is not None:
        fields.append("latitude=" + repr(float(latitude)))
    if longitude is not None:
        fields.append("longitude=" + repr(float(longitude)))
    fields.append('region="' + escape_field_string(region) + '"')
    fields.append('magnitude_type="' + escape_field_string(row["magnitude_type"] or "unknown") + '"')

    return "quake," + ",".join(tags) + " " + ",".join(fields) + " " + str(timestamp_ns)


def write_microbatch_to_influx(batch_df, batch_id):
    rows = batch_df.collect()
    lines = [line for line in (event_to_line(row.asDict(recursive=True)) for row in rows) if line]
    if not lines:
        print("InfluxDB batch", batch_id, ": no new unique earthquake events")
        return

    query = urlencode(
        {
            "org": INFLUX_ORG,
            "bucket": INFLUX_BUCKET,
            "precision": "ns",
        }
    )
    request = Request(
        INFLUX_URL + "/api/v2/write?" + query,
        data=("\n".join(lines) + "\n").encode("utf-8"),
        headers={
            "Authorization": "Token " + INFLUX_TOKEN,
            "Content-Type": "text/plain; charset=utf-8",
            "Accept": "application/json",
        },
        method="POST",
    )
    try:
        with urlopen(request, timeout=20) as response:
            if response.status not in (200, 204):
                raise RuntimeError("InfluxDB returned HTTP " + str(response.status))
        print("InfluxDB batch", batch_id, ": wrote", len(lines), "unique event(s)")
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError("InfluxDB HTTP " + str(exc.code) + ": " + body) from exc
    except URLError as exc:
        raise RuntimeError("Could not reach InfluxDB at " + INFLUX_URL + ": " + str(exc)) from exc


spark = (
    SparkSession.builder.appName("EMSC-Earthquake-Kafka-to-InfluxDB")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Do not set kafka.group.id manually. Spark creates a query-specific group.
raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_feed = raw_stream.select(
    from_json(col("value").cast("string"), feed_schema).alias("feed")
)

events = (
    parsed_feed.select(explode(col("feed.features")).alias("feature"))
    .select(
        col("feature.properties.unid").alias("event_id"),
        col("feature.properties.time").alias("event_time_utc"),
        col("feature.properties.flynn_region").alias("region"),
        col("feature.properties.mag").alias("magnitude"),
        col("feature.properties.magtype").alias("magnitude_type"),
        col("feature.properties.lat").alias("latitude"),
        col("feature.properties.lon").alias("longitude"),
        col("feature.properties.depth").alias("depth_km"),
    )
    .withColumn("event_ts", to_timestamp(col("event_time_utc")))
    .filter(col("event_id").isNotNull() & col("event_ts").isNotNull())
)

# A seven-day watermark bounds Spark's deduplication state. Repeated feed polls
# containing the same EMSC unid are emitted only once within that horizon.
unique_events = (
    events.withWatermark("event_ts", "7 days")
    .dropDuplicatesWithinWatermark(["event_id"])
    .select(
        "event_id",
        "event_ts",
        "region",
        "magnitude",
        "magnitude_type",
        "latitude",
        "longitude",
        "depth_km",
    )
)

query = (
    unique_events.writeStream.outputMode("append")
    .foreachBatch(write_microbatch_to_influx)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(processingTime="15 seconds")
    .start()
)

print("Spark is deduplicating EMSC events and writing new events to InfluxDB bucket metrics.")
query.awaitTermination()
