# Spark Structured Streaming job

Put the Spark job in this folder as **`stream_job.py`** (copy the exact file you ran in the project).

What the job does:

1. Reads Kafka topic `quakes_raw` (`kafka:9092`).
2. Parses each message with `from_json` (one message = one EMSC `FeatureCollection`).
3. `explode(features)`: one row per earthquake.
4. Removes duplicates by `properties.unid` (the feed repeats the latest 50 events on every poll).
5. Adds the magnitude class (`M_lt_3`, `M_3_to_4`, `M_4_to_5`, `M_5_to_6`, M ≥ 6) and any other enrichment.
6. Writes one point per earthquake to InfluxDB, measurement `quake`, in bucket `metrics`, timestamped with the **event time**.

Environment notes:

* Spark 4.3.0 (Scala 2.13, Java 21). The cluster has a master but no worker: run with `--master local[*]`.
* Kafka connector: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0`.
* `--conf spark.jars.ivy=/tmp/ivy` (the `spark` user cannot write to the default Ivy cache).
* The job reads the InfluxDB token from an **environment variable** .

Run:

```powershell
docker cp .\spark\stream_job.py spark-master:/tmp/stream_job.py
docker exec -d -e INFLUX_TOKEN="<your-token>" spark-master /opt/spark/bin/spark-submit --master "local[*]" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 --conf spark.jars.ivy=/tmp/ivy /tmp/stream_job.py
```


