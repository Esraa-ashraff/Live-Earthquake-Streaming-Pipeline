"""
Daily earthquake summary.

Reads one UTC day of raw EMSC data from the HDFS archive (written by Flume a2),
removes duplicates by event id (unid), computes a few simple numbers and writes
them to InfluxDB as measurement "quake_daily".

Safe to re-run: writing the same day again overwrites the same point.
"""
import json
import urllib.request
from datetime import timedelta

import pendulum
from airflow.exceptions import AirflowException
from airflow.sdk import Variable, dag, task

WEBHDFS = "http://namenode:9870/webhdfs/v1"
INFLUX_URL = "http://influxdb:8086"
INFLUX_ORG = "bigdata-org"
INFLUX_BUCKET = "metrics"
STRONG_MAG = 4.0


def _get_json(url):
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


@dag(
    dag_id="quakes_daily_summary",
    description="HDFS raw archive -> daily summary -> InfluxDB (quake_daily).",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 15, tz="UTC"),
    catchup=False,
    tags=["earthquakes", "hdfs", "influxdb"],
)
def quakes_daily_summary():

    @task(retries=1, retry_delay=timedelta(minutes=2))
    def summarize_day(ds=None):
        folder = f"/quakes/raw/dt={ds}"
        listing = _get_json(f"{WEBHDFS}{folder}?op=LISTSTATUS")
        entries = listing.get("FileStatuses", {}).get("FileStatus", [])

        # skip files that Flume is still writing (.tmp) and empty files
        files = sorted(
            e["pathSuffix"]
            for e in entries
            if e.get("type") == "FILE"
            and not e["pathSuffix"].endswith(".tmp")
            and e.get("length", 0) > 0
        )
        if not files:
            raise AirflowException(f"No finished files found in {folder}")

        # unid -> (magnitude, region); later files overwrite earlier ones,
        # so the newest version of an event wins.
        events = {}
        bad_lines = 0
        for name in files:
            url = f"{WEBHDFS}{folder}/{name}?op=OPEN"
            with urllib.request.urlopen(url, timeout=60) as response:
                text = response.read().decode("utf-8", errors="replace")
            for line in text.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    doc = json.loads(line)
                except ValueError:
                    bad_lines += 1
                    continue
                for feature in doc.get("features", []):
                    props = feature.get("properties", {})
                    unid = props.get("unid")
                    mag = props.get("mag")
                    # keep only events that happened on this UTC day
                    if not unid or mag is None:
                        continue
                    if str(props.get("time", ""))[:10] != ds:
                        continue
                    events[unid] = (float(mag), props.get("flynn_region"))

        if not events:
            raise AirflowException(f"No earthquake events for {ds} in {len(files)} files")

        mags = [m for m, _ in events.values()]
        strongest = max(events.values(), key=lambda v: v[0])
        summary = {
            "date": ds,
            "total": len(mags),
            "strong": sum(1 for m in mags if m >= STRONG_MAG),
            "max_mag": round(max(mags), 2),
            "avg_mag": round(sum(mags) / len(mags), 2),
            "strongest_region": strongest[1],
        }
        print(f"Files read: {len(files)}, unreadable lines: {bad_lines}")
        print(f"Summary: {summary}")
        return summary

    @task(retries=1, retry_delay=timedelta(minutes=1))
    def write_to_influx(summary):
        token = Variable.get("INFLUX_TOKEN")
        ts = pendulum.parse(summary["date"]).int_timestamp  # UTC midnight
        line = (
            "quake_daily,source=emsc "
            f"total={summary['total']}i,strong={summary['strong']}i,"
            f"max_mag={summary['max_mag']},avg_mag={summary['avg_mag']} {ts}"
        )
        url = (
            f"{INFLUX_URL}/api/v2/write"
            f"?org={INFLUX_ORG}&bucket={INFLUX_BUCKET}&precision=s"
        )
        request = urllib.request.Request(
            url,
            data=line.encode("utf-8"),
            method="POST",
            headers={
                "Authorization": f"Token {token}",
                "Content-Type": "text/plain; charset=utf-8",
            },
        )
        with urllib.request.urlopen(request, timeout=20) as response:
            if response.status != 204:
                raise AirflowException(f"InfluxDB answered {response.status}")
        print(f"Written to InfluxDB: {line}")

    write_to_influx(summarize_day())


quakes_daily_summary()
