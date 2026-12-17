# Project Documentation: Live Earthquake Streaming Pipeline


## 1. Purpose and value

The project turns raw seismic event records from a public source into simple answers anyone can read on a dashboard:

* How many earthquakes were recorded, and when?
* Where did they happen (map)?
* Which was the strongest, and where?
* How do magnitudes distribute (most are small, large ones are rare)?
* Which regions were most active?
* How does a day compare with other days (batch summaries from Airflow)?

Audience: students, the general public, journalists and researchers who want to explore real data.

### What the project is not

Earthquakes **cannot be predicted**. Neither the USGS nor any other scientists have ever predicted a major earthquake. Forecasting, prediction and early warning are three different things, and this project does none of them. It shows what already happened. The disclaimer is shown on the dashboard.

## 2. Project constraints (what the design had to respect)

1. Only real, live open data. No Python generators, simulators or synthetic data.
2. No custom code on the ingestion path: Flume itself reads the live source and writes to Kafka.
3. Architecture must follow the course pipeline: Source → Flume → Kafka → Flume → HDFS, and Kafka → Spark → InfluxDB → Grafana, with Airflow added for batch and orchestration.
4. Practical value that is understandable by a non-technical viewer.
5. Spark (processing, not ingestion) is written in PySpark.

## 3. Data source

**EMSC SeismicPortal**, FDSN event web service, GeoJSON output:

```
https://www.seismicportal.eu/fdsnws/event/1/query?limit=50&format=json
```

Opening this URL in a browser shows a `FeatureCollection` with the 50 most recent events worldwide. It is the data API, not the EMSC map website.

Verified fields in each feature's `properties`:

| Field | Meaning |
|---|---|
| `unid` | Unique event id, used for deduplication |
| `time` | Event time (UTC) |
| `lastupdate` | Last update of the event record |
| `flynn_region` | Flinn-Engdahl region name |
| `lat`, `lon` | Epicentre coordinates |
| `depth` | Depth in km (positive in the sample) |
| `mag`, `magtype` | Magnitude and its type |

Notes:

* One HTTP response = one **envelope** with up to 50 events. One Kafka message is therefore not one earthquake.
* The feed is worldwide. Egypt-area events are only a small fraction at any time.
* EMSC also publishes a WebSocket (true push). It was not used because Flume has no WebSocket source and the project forbids custom ingestion code.

## 4. Architecture and data flow

```
EMSC feed
  │  curl every 60 s (Flume exec source)
  ▼
Flume a1 ──► Kafka topic quakes_raw ──┬──► Flume a2 ──► HDFS /quakes/raw/dt=YYYY-MM-DD ──► Airflow ──┐
                                      │                                                              ▼
                                      └──► Spark Structured Streaming ──────────────────────► InfluxDB ──► Grafana
```

Step by step:

1. **Pull.** Flume agent `a1` runs `curl` in a loop through an `exec` source. Each poll's JSON is flattened to one line (`tr -d '[:cntrl:]'`), so one poll equals one Flume event. An interceptor drops empty lines (failed downloads).
2. **Buffer and publish.** The event goes through a small memory channel to a Kafka sink and lands in topic `quakes_raw`.
3. **Archive (batch path).** Flume agent `a2` consumes `quakes_raw` and writes the raw lines to HDFS, one folder per UTC day, one new file every 2 minutes.
4. **Process (speed path).** Spark Structured Streaming reads `quakes_raw`, parses the JSON, explodes `features` into one row per earthquake, removes duplicates by `unid`, adds classes, and writes to InfluxDB.
5. **Daily summary (batch path).** An Airflow DAG reads one finished day from HDFS (WebHDFS), deduplicates, computes the totals and writes `quake_daily` to InfluxDB.
6. **Visualise.** Grafana queries InfluxDB with Flux and renders the panels.

This is a small **Lambda-style** design: a speed layer for fresh numbers and a batch layer for a complete, re-computable history. Both layers read from the same Kafka topic, and the raw archive in HDFS is the source of truth that can always be re-processed.

## 5. Components and versions

| Component | Image / version | Role | Notes |
|---|---|---|---|
| Flume | `bigdata-flume:1.11.0` (built from `eclipse-temurin:8-jdk`) | Ingestion and archiving | Container is started with `sleep infinity`; agents are started manually |
| Kafka | `apache/kafka` (KRaft, single broker) | Message broker | Advertised listener `kafka:9092`; host port 19092 |
| Spark | `apache/spark` 4.3.0 (Scala 2.13, Java 21) | Streaming processing | Master only, no worker: run with `--master local[*]` |
| HDFS | `bde2020/hadoop-namenode` and `-datanode` `2.0.0-hadoop3.2.1-java8` | Raw archive | NameNode RPC `8020`, WebHDFS `9870` (UI on host `19870`) |
| Airflow | `apache/airflow` 3.4.1 (Python 3.13) | Orchestration | UI on host port `8082`; DAGs use `airflow.sdk` |
| InfluxDB | `influxdb:2.7` | Time-series store | Org `bigdata-org`, bucket `metrics` |
| Grafana | `grafana/grafana` | Dashboard | Port 3000, Flux data source |

> Several of these use the `latest` tag. For a reproducible submission, pin the exact versions you ran (`docker images`).

All containers share the external Docker network `bigdata-net` and reach each other by container name (`kafka`, `namenode`, `influxdb`, ...).

## 6. Component details

### 6.1 Flume agent a1: EMSC → Kafka

File: `flume/conf/quakes-source.conf`

* Source type `exec`, shell `/bin/sh -c`, command: an endless `while true` loop that runs `curl -fsS -m 30 '<feed url>' | tr -d '[:cntrl:]'; echo; sleep 60`.
* `restart = true` so the loop is relaunched if it ever exits; `logStdErr = true` so `curl` errors appear in the Flume log.
* Interceptor `regex_filter` with regex `^$` and `excludeEvents = true` drops empty lines.
* Memory channel (capacity 200, transaction capacity 20).
* Kafka sink to `kafka:9092`, topic `quakes_raw`, `acks = 1`, batch size 1.

Why `exec` + `curl`: it is the only way for Flume to read an HTTP feed without writing custom code.

Agents run with `-Xmx512m`, because `flume-ng` defaults to a 20 MB heap.

### 6.2 Flume agent a2: Kafka → HDFS

File: `flume/conf/quakes-archive.conf`

* `KafkaSource` on topic `quakes_raw`, consumer group `flume-hdfs-archive`, `auto.offset.reset = earliest` (so the first start also archives older messages).
* Memory channel (capacity 1000).
* HDFS sink path `hdfs://namenode:8020/quakes/raw/dt=%Y-%m-%d`, `DataStream` / `Text`, `useLocalTimeStamp = true` (the Flume container runs in UTC, so partitions are **UTC days**), roll every 120 s, close idle files after 60 s.
* While a file is open it has a `.tmp` suffix; consumers must skip `.tmp` files.

**The stock Flume image has no Hadoop client libraries.** To make the HDFS sink work, Hadoop 3.2.1 jars are copied from the NameNode container into the Flume container, Flume's old `guava-11` is replaced by Hadoop's `guava-27`, and agent a2 is started with an explicit classpath (`-C`). See the RUNBOOK for the exact commands, and the troubleshooting section for why.

### 6.3 HDFS

Single NameNode + single DataNode. Data volumes are Docker volumes mounted at `/hadoop/dfs/name` and `/hadoop/dfs/data`: **never delete these volumes and never format the NameNode**.

The DataNode must be started with `CORE_CONF_fs_defaultFS=hdfs://namenode:8020`. Without it, the image's start-up script writes the DataNode's own hostname into `core-site.xml`, so the DataNode never registers with the NameNode and the cluster reports 0 B capacity.

Raw archive layout:

```
/quakes/raw/dt=2026-12-15/quakes.1797346061025
/quakes/raw/dt=2026-12-15/quakes.1797346061026
...
```

One line in a file = one full EMSC response (a JSON `FeatureCollection` with up to 50 events). A day holds on the order of hundreds to a thousand small files (about 8 MB per day).

### 6.4 Spark Structured Streaming

File: `spark/` (see `spark/README.md`).

Logic: read Kafka `quakes_raw` → `from_json` → `explode(features)` → deduplicate by `unid` → add the magnitude class (and other enrichments) → write to InfluxDB.

Runtime notes for this environment:

* Spark has a master but no worker: use `--master local[*]`.
* Kafka connector package for this Spark/Scala version: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0`.
* The `spark` user cannot write to the default Ivy cache: set `spark.jars.ivy=/tmp/ivy`.
* The InfluxDB token is passed through the environment, not hard-coded.

### 6.5 InfluxDB data model

Bucket: `metrics`, organisation `bigdata-org`.

**Measurement `quake`** (written by Spark; one point per earthquake, timestamped with the event time). As used by the dashboard panels:

| Kind | Name | Meaning |
|---|---|---|
| tag | `event_id` | EMSC `unid` |
| tag | `mag_class` | `M_lt_3`, `M_3_to_4`, `M_4_to_5`, `M_5_to_6`, and the class for M ≥ 6 |
| field | `magnitude` | Magnitude |
| field | `depth_km` | Depth in km |
| field | `region` | Region name |
| field | `flynn_region` | Flinn-Engdahl region name |
| fields | latitude / longitude | Used by the map panel |

> Run the schema queries in `grafana/queries.md` to list the exact tag and field names in your bucket; use those names in your queries.

**Measurement `quake_daily`** (written by Airflow; one point per UTC day at 00:00 UTC): tag `source=emsc`; fields `total` (int), `strong` (int, magnitude ≥ 4), `max_mag`, `avg_mag`. Re-running a day overwrites the same point, so the DAG is safe to repeat.

### 6.6 Airflow DAGs

Folder `airflow/dags/`. Both DAGs use only the Python standard library to talk to HDFS (WebHDFS on `namenode:9870`) and InfluxDB (HTTP write API), so no extra packages are needed.

| DAG | Schedule | What it does |
|---|---|---|
| `hdfs_quakes_archive_check` | hourly | Read-only health check: finds the latest `dt=` partition, lists its files and fails if there are none |
| `quakes_daily_summary` | daily | For day `D` (the run's `ds`): reads every finished file of `dt=D`, skips `.tmp` files, deduplicates by `unid`, keeps events whose `time` is on day `D`, computes `total`, `strong`, `max_mag`, `avg_mag`, writes `quake_daily` to InfluxDB |

The InfluxDB token is read from the Airflow **Variable** `INFLUX_TOKEN` (names containing `token` are masked in the UI and logs). A tested example run for 2026-12-16: 1428 files read, 0 unreadable lines, 308 events, 32 strong (M ≥ 4), strongest 5.7, mean 2.53.

Notes:

* New DAGs start **paused**: enable them in the Airflow UI.
* Events are counted on the day they **occurred** (UTC), not the day they were archived.
* A partial first day (the archive started mid-day) gives a smaller number; that is expected.

### 6.7 Grafana dashboard

Data source: InfluxDB with the Flux query language, URL `http://influxdb:8086`, organisation `bigdata-org`, default bucket `metrics`, API token.

Panels: Global Earthquake Map, Earthquakes per Hour (global), Largest Recorded Magnitude, Largest Recorded Place, Recent Earthquake Events (table), Earthquakes by Magnitude Class, Top 10 Recorded Regions, plus the daily summary from `quake_daily`. All queries are in `grafana/queries.md`.

Rules learned the hard way: one Flux query per panel (or per query row); use `v.timeRangeStart` / `v.timeRangeStop` so panels follow the dashboard time picker; add `group()` after `pivot()` before sorting a table, otherwise Grafana shows one table per event.

## 7. Design decisions and why

| Decision | Reason |
|---|---|
| Polling with `exec` + `curl` | Flume has no HTTP/WebSocket source; keeps the "no custom ingestion code" rule |
| One Kafka message per poll (an envelope of up to 50 events) | Simplest ingestion; flattening happens in Spark/Airflow |
| Dedupe by `unid` in Spark and Airflow | The feed repeats the latest 50 events on every poll |
| Separate Flume agents (a1 and a2) | a1 only talks to the internet; a2 only archives. Failures stay isolated |
| Kafka as the single hand-off point | Both layers consume the same data independently and can be restarted independently |
| Raw archive partitioned by UTC day | Easy for Airflow to select "one day", and safe to recompute |
| Airflow Variable for the token | Secrets never appear in code or in Git |
| Stdlib-only DAGs | The Airflow image needs no extra packages |
| Event-time (not ingest-time) for `quake` points and daily counts | Charts show when earthquakes happened, not when we noticed |

## 8. Testing status (what was verified, honestly)

Verified on the project environment:

* Live EMSC JSON reaches Kafka through Flume a1 (real earthquake features: `unid`, `time`, `flynn_region`, `lat`, `lon`, `depth`, `mag`, `magtype`).
* Flume a2 writes files into HDFS and they are listable and readable (NameNode UI and `hdfs dfs`).
* HDFS shows a live DataNode with non-zero capacity; a write/read test passed.
* Airflow reaches WebHDFS and InfluxDB; both DAGs ran successfully (`airflow dags test`).
* Grafana renders the dashboard from InfluxDB.

Not covered: load testing, failure-recovery tests (agent crash, broker restart), long-running stability beyond a few days.

## 9. Glossary

* **Streaming:** processing data continuously as it arrives.
* **Polling:** asking the source for new data on a timer (as opposed to the source pushing it).
* **Flume agent:** a small program with a source, a channel (buffer) and a sink.
* **Kafka topic:** a named, append-only log of messages that many consumers can read.
* **HDFS:** Hadoop's distributed file system; here a raw, append-only archive.
* **Deduplication:** keeping one copy of each event (by `unid`).
* **Time series:** values indexed by time, stored in InfluxDB.
* **Flux:** InfluxDB 2's query language.
* **DAG:** an Airflow workflow, a graph of tasks with a schedule.
* **Magnitude:** a number describing the energy released; each +1 is roughly 32 times more energy.


## 10. Sources

* EMSC SeismicPortal: https://www.seismicportal.eu/ and the FDSN event service documentation
* USGS FAQ on earthquake prediction: https://www.usgs.gov/faqs/can-you-predict-earthquakes
* Apache Flume, Kafka, Spark, Hadoop, Airflow, InfluxDB and Grafana official documentation
