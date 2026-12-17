# Live Earthquake Streaming Pipeline

**EMSC SeismicPortal → Flume → Kafka → (Spark Streaming → InfluxDB → Grafana) + (Flume → HDFS → Airflow → InfluxDB)**

A Big Data streaming project (NTI Big Data Engineering track) that monitors **real, live earthquake events** published by the Euro-Mediterranean Seismological Centre (EMSC), with a focus on Egypt and the Eastern Mediterranean. Every record comes from a live public source: no generators, no simulated data, and no custom code on the ingestion path.

> **Disclaimer.** This project is for **monitoring and public awareness only**. It shows earthquakes that *already happened*. It does **not** predict earthquakes, does **not** provide early warning, and cannot tell whether an area is safe. Earthquakes cannot be predicted.

---

## Architecture

```mermaid
flowchart LR
    EMSC["EMSC SeismicPortal<br/>FDSN GeoJSON feed"] -->|"curl every 60 s"| A1["Flume agent a1<br/>(exec source)"]
    A1 --> K[("Kafka<br/>topic quakes_raw")]
    K --> A2["Flume agent a2<br/>(Kafka source, HDFS sink)"]
    A2 --> H[("HDFS raw archive<br/>/quakes/raw/dt=YYYY-MM-DD")]
    K --> S["Spark Structured Streaming<br/>parse, deduplicate, enrich"]
    S --> I[("InfluxDB 2.7<br/>bucket metrics")]
    H --> AF["Airflow DAGs<br/>daily summary + archive check"]
    AF --> I
    I --> G["Grafana dashboard"]
```

| Layer | What it does | Tool |
|---|---|---|
| Source | Real earthquake events, updated continuously | EMSC SeismicPortal (FDSN GeoJSON) |
| Ingestion | Polls the feed every 60 s and publishes it to Kafka | Apache Flume 1.11.0 (`exec` source running `curl`) |
| Broker | Decouples ingestion, processing and archiving | Apache Kafka (KRaft) |
| Speed layer | Parse JSON, remove duplicates, enrich, write time series | Spark 4.3.0 Structured Streaming |
| Batch layer | Durable raw archive + scheduled daily summaries | Flume a2 → HDFS (Hadoop 3.2.1) → Airflow 3.4.1 |
| Serving | Time-series storage and dashboard | InfluxDB 2.7 + Grafana |

## Repository layout

```
.
├── README.md                     ← you are here
├── docs/
│   ├── PROJECT_DOCUMENTATION.md  ← full explanation of every part, design decisions, data model
│   └── RUNBOOK.md                ← exact start/stop/verify commands + troubleshooting
├── flume/
│   ├── Dockerfile                ← Flume 1.11.0 image
│   └── conf/
│       ├── quakes-source.conf    ← agent a1: EMSC → Kafka
│       └── quakes-archive.conf   ← agent a2: Kafka → HDFS
├── spark/                        ← Spark Structured Streaming job (see spark/README.md)
├── airflow/dags/
│   ├── hdfs_quakes_archive_check.py   ← hourly: is the archive filling up?
│   └── quakes_daily_summary.py        ← daily: HDFS → summary → InfluxDB
├── grafana/                      ← Flux queries for every panel (+ exported dashboard JSON)
├── docker/                       ← compose templates (no secrets)
└── evidence/                     ← screenshots of the working pipeline
```

## Quick start

Full details and troubleshooting are in [`docs/RUNBOOK.md`](docs/RUNBOOK.md). Short version:

**Prerequisites:** Windows + Docker Desktop (WSL2 backend), at least 8 GB RAM given to WSL2, internet access.

1. **Network:** `docker network create bigdata-net`
2. **Start the services** (HDFS NameNode/DataNode, Kafka, InfluxDB, Grafana, Flume, Spark, Airflow). See `docker/` and the RUNBOOK.
3. **Create the Kafka topic**
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
     --topic quakes_raw --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
   ```
4. **Start Flume agent a1** (EMSC → Kafka) and **a2** (Kafka → HDFS), each in its own terminal (the exact commands are in the RUNBOOK).
5. **Start the Spark job** (Kafka → InfluxDB).
6. **Airflow:** set the InfluxDB token as a Variable (never in code) and enable the two DAGs.
   ```bash
   docker exec airflow airflow variables set INFLUX_TOKEN "<your-token>"
   ```
7. **Grafana:** add an InfluxDB (Flux) data source and build the panels from [`grafana/queries.md`](grafana/queries.md).

## Dashboard

Panels: global earthquake map, earthquakes per hour, largest recorded magnitude, largest recorded place, recent events table, earthquakes by magnitude class, top-10 regions, and a daily-summary panel fed by Airflow. A visible text panel repeats the "no prediction / no early warning" disclaimer.

Screenshots are in [`evidence/`](evidence/).

## Data

* **Feed:** `https://www.seismicportal.eu/fdsnws/event/1/query?limit=50&format=json` (latest 50 events, worldwide).
* The feed is **polled**, not pushed, so the same event appears in many polls. Consumers remove duplicates by the event id (`unid`).
* The global feed contains few events near Egypt at any given time; the map highlights the region but does not depend on a new Egypt event during a demo.

## Honest limitations

* Polling every 60 s, not true push (Flume has no WebSocket source).
* One Kafka message is an *envelope* containing up to 50 events, not one event.
* Single-node HDFS (replication shows 3 but only one DataNode exists, so blocks report as under-replicated; harmless for this project).
* Single Kafka broker, memory channels in Flume (an agent crash can lose the few messages in flight).
* Educational project: not an alert system.

## Security note

Never commit passwords, API tokens or `.env` files. The InfluxDB token lives only in an Airflow Variable and in your local environment. See `.gitignore` and `.env.example`.

## License / author

*Add your license and your name here.*
