# Runbook: start, verify, stop, troubleshoot

All commands are for **Windows PowerShell** with Docker Desktop (WSL2). Project folder on the original machine: `E:\BigDataLab`. Adapt paths to yours.

> Some containers were created with your own compose files or `docker run` commands that are not part of this repository. Where a command depends on those, the text says so. Use the exact names you have (`docker ps -a`).

## 0. One-time preparation

### 0.1 Resources

Give WSL2 enough memory (about 8 GB). Create `%UserProfile%\.wslconfig`:

```ini
[wsl2]
memory=8GB
processors=4
swap=2GB
```

Then run `wsl --shutdown` and restart Docker Desktop. Stop anything not needed (for example `docker stop elasticsearch`, which this project does not use).

### 0.2 Docker network

```powershell
docker network create bigdata-net
```

All containers must be attached to it.

### 0.3 Containers

The pipeline expects containers with these names: `namenode`, `datanode`, `kafka`, `influxdb`, `grafana`, `flume`, `spark-master`, `airflow`. Ports used on the host: Grafana 3000, InfluxDB 8086, Kafka 19092, NameNode UI 19870, Spark UI 8080, Airflow 8082.

* `docker/metrics-compose.example.yml` is a template for InfluxDB + Grafana (copy to `metrics-compose.yml`, fill in a `.env`).
* The Flume image is built from `flume/Dockerfile` (see 0.4).
* **DataNode.** It must know where the NameNode is (see Troubleshooting #1). The working command:
  ```powershell
  docker run -d --name datanode --network bigdata-net `
    -e CORE_CONF_fs_defaultFS=hdfs://namenode:8020 `
    -v <your-datanode-volume>:/hadoop/dfs/data `
    bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
  ```
  Reuse your **existing** volume. Never add `-v` to `docker rm`, never format the NameNode.
* Kafka, NameNode, Spark and Airflow containers: use the compose file or command you already have.

Check HDFS:

```powershell
docker exec namenode hdfs dfsadmin -report
```

Expected: `Live datanodes (1)` and capacity greater than 0.

### 0.4 Flume image and Hadoop client jars

Build the Flume image (the Flume container then runs `sleep infinity`, and agents are started with `docker exec`).

The Flume image **does not contain the Hadoop client libraries**, which agent a2 needs for the HDFS sink. Copy them from the NameNode container (same Hadoop 3.2.1) and fix the Guava version:

```powershell
# 1) copy Hadoop to the host (about 900 MB) - do NOT commit this folder to Git
docker cp namenode:/opt/hadoop-3.2.1 .\hadoop-3.2.1

# 2) copy only what is needed into the Flume container
docker exec flume mkdir -p /opt/hadoop-3.2.1/share/hadoop
docker cp .\hadoop-3.2.1\share\hadoop\common flume:/opt/hadoop-3.2.1/share/hadoop/
docker cp .\hadoop-3.2.1\share\hadoop\hdfs   flume:/opt/hadoop-3.2.1/share/hadoop/
docker cp .\hadoop-3.2.1\bin     flume:/opt/hadoop-3.2.1/
docker cp .\hadoop-3.2.1\libexec flume:/opt/hadoop-3.2.1/
docker cp .\hadoop-3.2.1\etc     flume:/opt/hadoop-3.2.1/

# 3) replace Flume's old Guava with Hadoop's
docker exec flume sh -c "mv /opt/flume/lib/guava-11.0.2.jar /opt/flume/guava-11.0.2.jar.bak && cp /opt/hadoop-3.2.1/share/hadoop/common/lib/guava-*.jar /opt/flume/lib/"
```

These files live inside the container: they survive `docker stop/start` but are lost if the container is **recreated**. To make it permanent, add the copy step to `flume/Dockerfile`.

## 1. Start order

1. `namenode`, then `datanode`
2. `kafka`
3. `influxdb`, `grafana`
4. `flume`, `spark-master`, `airflow`

```powershell
docker start namenode datanode kafka influxdb grafana flume spark-master airflow
docker ps --format "table {{.Names}}`t{{.Status}}"
```

Create the topic once:

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic quakes_raw --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

## 2. Flume agents

Put `flume/conf/*.conf` into the folder that is mounted at `/opt/flume/custom-conf` in the Flume container (on the original machine: `E:\BigDataLab\flume\conf`).

Each agent runs in its own terminal and stays running.

**a1: EMSC → Kafka**
```powershell
docker exec -it flume /opt/flume/bin/flume-ng agent -n a1 -c /opt/flume/conf -f /opt/flume/custom-conf/quakes-source.conf -Xmx512m -Dflume.root.logger=INFO,console
```

**a2: Kafka → HDFS**
```powershell
docker exec -it flume /opt/flume/bin/flume-ng agent -n a2 -c /opt/flume/conf -f /opt/flume/custom-conf/quakes-archive.conf -C "/opt/hadoop-3.2.1/share/hadoop/common/*:/opt/hadoop-3.2.1/share/hadoop/common/lib/*:/opt/hadoop-3.2.1/share/hadoop/hdfs/*:/opt/hadoop-3.2.1/share/hadoop/hdfs/lib/*" -Xmx384m -Dflume.root.logger=INFO,console
```

Do **not** set `HADOOP_HOME` for a2 (see Troubleshooting #3).

**Verify**
```powershell
# one real message from Kafka (a long JSON line with "features":[...])
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic quakes_raw --from-beginning --max-messages 1

# files in HDFS after a few minutes
docker exec namenode hdfs dfs -ls -R /quakes/raw
```

NameNode UI: http://localhost:19870 → Utilities → Browse the file system → `/quakes/raw`.

## 3. Spark job

Copy the job into the Spark container and submit it (adapt the file name and the token variable to your job; see `spark/README.md`):

```powershell
docker cp .\spark\stream_job.py spark-master:/tmp/stream_job.py
docker exec -d -e INFLUX_TOKEN="<your-token>" spark-master /opt/spark/bin/spark-submit --master "local[*]" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 --conf spark.jars.ivy=/tmp/ivy /tmp/stream_job.py
```

Spark does not survive a container restart; start it again after rebooting.

## 4. InfluxDB token

Create a token in the InfluxDB UI (http://localhost:8086 → Load Data → API Tokens) or:

```powershell
docker exec influxdb influx auth create --org bigdata-org --all-access --description quakes
```

Copy the token into a local note. **Never commit it or paste it in chat.**

## 5. Airflow

```powershell
# store the token (masked in the UI and logs because the name contains "token")
docker exec airflow airflow variables set INFLUX_TOKEN "<your-token>"

# check that DAGs load
docker exec airflow airflow dags list-import-errors
docker exec airflow airflow dags list | findstr quakes

# test without waiting for the schedule
docker exec airflow airflow dags test hdfs_quakes_archive_check
docker exec airflow airflow dags test quakes_daily_summary 2026-12-16
```

Enable both DAGs in the UI (http://localhost:8082); new DAGs are paused by default. The Airflow 3 login user is `admin`; the password is generated on first start (look in `/opt/airflow/simple_auth_manager_passwords.json.generated` inside the container or in the container logs).

## 6. Grafana

1. Add a data source: **InfluxDB**, query language **Flux**, URL `http://influxdb:8086`, organisation `bigdata-org`, default bucket `metrics`, token.
2. Create one panel per query from `grafana/queries.md`.
3. Dashboard settings: time range "Last 7 days", timezone `Africa/Cairo`.

## 7. Stop / restart

```powershell
# stop only the pipeline processes: press Ctrl+C in the Flume terminals
docker stop flume spark-master airflow grafana influxdb kafka datanode namenode
```

Kafka keeps messages while a2 or Spark are stopped; they resume from where they stopped. Data is kept in Docker volumes: do **not** use `docker compose down -v`, `docker volume rm` or `docker system prune --volumes`.

## 8. Troubleshooting (problems that actually happened)

| # | Symptom | Cause | Fix |
|---|---|---|---|
| 1 | `dfsadmin -report` shows `Configured Capacity: 0`; DataNode `fs.defaultFS` is `hdfs://<container-id>:8020`; manual edit of `core-site.xml` disappears after restart | The bde2020 image regenerates `core-site.xml` from environment variables at every start; without `CORE_CONF_fs_defaultFS` the DataNode points at itself | Recreate **only the DataNode** with `-e CORE_CONF_fs_defaultFS=hdfs://namenode:8020` and the **same data volume** (rename the old container first). Never format, never `-v` |
| 2 | Flume a2: `NoClassDefFoundError: org/apache/hadoop/io/SequenceFile$CompressionType` | Flume image has no Hadoop client jars | Copy Hadoop jars (section 0.4) and start a2 with `-C` |
| 3 | `ERROR: Invalid HADOOP_YARN_HOME` and the same NoClassDefFound error | With `HADOOP_HOME` set, `flume-ng` runs `hadoop classpath`, which fails because the YARN folder was not copied | Do not set `HADOOP_HOME`; pass the jar folders with `-C` |
| 4 | Guava errors (`NoSuchMethodError` in `Preconditions`) | Flume's `guava-11` is too old for Hadoop 3.2.1 | Replace with Hadoop's `guava-27` (section 0.4 step 3) |
| 5 | `docker cp` of the whole Hadoop folder seems to hang | About 900 MB in thousands of small files, slow on Windows | Copy only `share/hadoop/common`, `share/hadoop/hdfs`, `bin`, `libexec`, `etc` |
| 6 | Flume dies with `OutOfMemoryError` or is slow | `flume-ng` default heap is 20 MB | Pass `-Xmx512m` (a1) / `-Xmx384m` (a2) |
| 7 | `curl: (23)` when testing with `head` | `head` closed the pipe | Harmless, not a download failure |
| 8 | Kafka consumer prints a rebalance protocol warning | Informational | Ignore |
| 9 | Spark cannot download the Kafka connector (permission denied on Ivy dir) | The `spark` user cannot write the default Ivy cache | `--conf spark.jars.ivy=/tmp/ivy` |
| 10 | Containers exit with code 137 | Out of memory | Stop unused containers (Elasticsearch), raise `.wslconfig` memory |
| 11 | Grafana: a second query pasted under the first errors out | Only one Flux query per query box | One query per panel (or add a new query row) |
| 12 | Grafana panel empty | Wrong bucket (`quakes` vs `metrics`) or wrong field names | Use your real bucket; list names with the schema queries in `grafana/queries.md` |
| 13 | Grafana table shows one table per event / odd column names | `pivot()` output is split in many tables | Add `\|> group()` after `pivot()` |
| 14 | Airflow DAG task: `KeyError: 'INFLUX_TOKEN'` or HTTP 401 | Variable missing or wrong token | `airflow variables set INFLUX_TOKEN ...` |
| 15 | Daily DAG: `No finished files found` | No archive for that date (or only `.tmp` files) | Use a date that has data; a2 must have been running |
| 16 | Airflow cannot read a file: name resolution error for a container id | WebHDFS redirects `OPEN` to the DataNode hostname | Both containers must be on `bigdata-net`; if it still fails, report the exact error |
| 17 | `Under replicated blocks` in the HDFS report | Replication factor 3 with one DataNode | Harmless; set `dfs.replication=1` to silence it |
| 18 | The same earthquake appears many times in raw data | Feed returns the latest 50 events on every poll | By design; consumers deduplicate by `unid` |
