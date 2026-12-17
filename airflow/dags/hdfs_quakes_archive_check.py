import json
import urllib.request
from datetime import timedelta

import pendulum
from airflow.exceptions import AirflowException
from airflow.sdk import dag, task


WEBHDFS = "http://namenode:9870/webhdfs/v1"


@dag(
    dag_id="hdfs_quakes_archive_check",
    description="Read-only check of the latest earthquake archive partition in HDFS.",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 12, 17, tz="UTC"),
    catchup=False,
    tags=["earthquakes", "hdfs", "archive"],
)
def hdfs_quakes_archive_check():

    @task(retries=1, retry_delay=timedelta(minutes=2))
    def check_latest_partition():
        root_url = f"{WEBHDFS}/quakes/raw?op=LISTSTATUS"

        with urllib.request.urlopen(root_url, timeout=20) as response:
            root_data = json.loads(response.read().decode("utf-8"))

        root_entries = root_data.get("FileStatuses", {}).get("FileStatus", [])
        partitions = [
            entry["pathSuffix"]
            for entry in root_entries
            if entry.get("type") == "DIRECTORY"
            and entry.get("pathSuffix", "").startswith("dt=")
        ]

        if not partitions:
            raise AirflowException("No dt= date partitions found under /quakes/raw")

        latest_partition = max(partitions)
        partition_url = (
            f"{WEBHDFS}/quakes/raw/{latest_partition}?op=LISTSTATUS"
        )

        with urllib.request.urlopen(partition_url, timeout=20) as response:
            partition_data = json.loads(response.read().decode("utf-8"))

        entries = partition_data.get("FileStatuses", {}).get("FileStatus", [])
        files = [entry for entry in entries if entry.get("type") == "FILE"]

        if not files:
            raise AirflowException(
                f"The latest partition {latest_partition} contains no files"
            )

        total_bytes = sum(entry.get("length", 0) for entry in files)

        print("HDFS archive check: OK")
        print(f"Latest partition: {latest_partition}")
        print(f"Files in latest partition: {len(files)}")
        print(f"Total bytes in latest partition: {total_bytes}")

    check_latest_partition()


hdfs_quakes_archive_check()