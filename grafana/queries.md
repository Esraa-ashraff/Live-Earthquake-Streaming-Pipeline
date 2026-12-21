# Grafana Queries — Earthquake Monitoring Pipeline

These Flux queries use the Grafana InfluxDB data source configured for **Flux**, bucket `metrics`, measurement `quake`, and the dashboard's selected time range. The stored fields discussed in the project include `magnitude`, `latitude`, `longitude`, `depth_km`, and `region`. Tags include `event_id` and `mag_class`.

Use the dashboard time picker to select a period (for example, **Last 7 days**). The `v.timeRangeStart` and `v.timeRangeStop` variables below follow that selection.

## 1. Earthquakes per hour

**Panel:** Time series (bars are a useful style)  
**Meaning:** Number of stored magnitude records in each hour of the selected range.

```flux
from(bucket: "metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "quake" and r._field == "magnitude")
  |> group(columns: [])
  |> aggregateWindow(every: 1h, fn: count, createEmpty: false)
```

## 2. Total events in selected range

**Panel:** Stat  
**Meaning:** Count of stored `magnitude` records in the selected time range.

```flux
from(bucket: "metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "quake" and r._field == "magnitude")
  |> group(columns: [])
  |> count(column: "_value")
```

## 3. Largest recorded magnitude

**Panel:** Stat  
**Meaning:** Maximum stored magnitude within the selected time range. This query returns the number, not the event's region or ID.

```flux
from(bucket: "metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "quake" and r._field == "magnitude")
  |> group(columns: [])
  |> max(column: "_value")
```

## 4. Events by magnitude class

**Panel:** Bar chart  
**Category field:** `mag_class`  
**Value field:** `earthquake_count`

```flux
from(bucket: "metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "quake" and r._field == "magnitude")
  |> group(columns: ["mag_class"])
  |> count(column: "_value")
  |> keep(columns: ["mag_class", "_value"])
  |> group(columns: [])
  |> rename(columns: {_value: "earthquake_count"})
  |> sort(columns: ["mag_class"])
```

## 5. Top 10 recorded regions

**Panel:** Bar chart  
**Category field:** `place`  
**Value field:** `_value` (record count)

```flux
from(bucket: "metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "quake" and r._field == "region")
  |> map(fn: (r) => ({r with place: r._value, _value: 1.0}))
  |> group(columns: ["place"])
  |> sum(column: "_value")
  |> keep(columns: ["place", "_value"])
  |> group(columns: [])
  |> sort(columns: ["_value"], desc: true)
  |> limit(n: 10)
```

`region` is the geographic label stored from the source; it is not guaranteed to be a country name. This chart counts the records present in InfluxDB for each label during the selected range.

## 6. Global earthquake map

**Panel:** Geomap  
**Location mode:** Auto (detected `latitude` and `longitude` coordinates).  
**Note:** Keep this query numeric-only. Including the text `region` field in this pivot caused a Flux schema collision between string and float values.

```flux
from(bucket: "metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) =>
    r._measurement == "quake" and
    contains(value: r._field, set: ["magnitude", "latitude", "longitude", "depth_km"])
  )
  |> group(columns: ["event_id"])
  |> pivot(rowKey: ["_time", "event_id"], columnKey: ["_field"], valueColumn: "_value")
  |> keep(columns: ["_time", "event_id", "magnitude", "latitude", "longitude", "depth_km"])
  |> group(columns: [])
  |> sort(columns: ["_time"], desc: true)
  |> limit(n: 500)
```

## 7. Region values only

Useful for checking the human-readable source labels stored in InfluxDB.

```flux
from(bucket: "metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "quake" and r._field == "region")
  |> keep(columns: ["_time", "event_id", "_value"])
  |> rename(columns: {_value: "place"})
  |> sort(columns: ["_time"], desc: true)
  |> limit(n: 20)
```

## 8. Largest magnitude with its region — not yet confirmed

The project conversation ended before this joined query's result was confirmed. It separates numeric magnitude values from string region values, then joins the maximum event to its region using `_time` and `event_id`. Use a **Table** panel to show `magnitude` and `place`.

```flux
largest =
  from(bucket: "metrics")
    |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
    |> filter(fn: (r) => r._measurement == "quake" and r._field == "magnitude")
    |> keep(columns: ["_time", "event_id", "_value"])
    |> group(columns: [])
    |> max(column: "_value")
    |> rename(columns: {_value: "magnitude"})

places =
  from(bucket: "metrics")
    |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
    |> filter(fn: (r) => r._measurement == "quake" and r._field == "region")
    |> keep(columns: ["_time", "event_id", "_value"])
    |> rename(columns: {_value: "place"})
    |> group(columns: [])

join(
  tables: {m: largest, p: places},
  on: ["_time", "event_id"]
)
  |> keep(columns: ["_time", "event_id", "magnitude", "place"])
```


