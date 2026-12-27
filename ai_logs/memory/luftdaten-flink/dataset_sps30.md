---
name: dataset-sps30
description: "SPS30 sensor dataset used for the benchmark — source, schema, why this sensor type, and preprocessing quirks"
metadata: 
  node_type: memory
  type: project
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-07-25T10:47:19.880Z
---

Source: Sensor.Community (Luftdaten) public archive (archive.sensor.community/<year>/<date>/), one gzipped CSV per sensor per day, merged with fetch_sps30_data_for_month.py (parallel download+retry+resume). Final file: ~/datasets/sps30_2021_2022_parsed_timestamp_comma_separated_clean.csv, 30,265,013 rows.

Sensor type SPS30 was chosen over SDS011/DHT22/BME280 because it has the richest field set — 10 numeric fields across 3 physical dimensions (mass concentration, number concentration, particle size) — enabling 5 genuinely different queries (Q1-Q5, src/main/java/.../jobs/).

Schema (18 comma-separated fields, indices 0-17): sensor_id, sensor_type(=SPS30), location, lat, lon, timestamp(ISO8601), P1(=PM10, Luftdaten naming is counterintuitive), P4(PM4.0), P2(PM2.5), P0(PM1.0), N10, N4, N25, N1, N05 (number concentrations), TS (typical particle size), timestampParsed (epoch ms, added during preprocessing — NES needs this since it can't parse ISO strings), datagenTimestamp (epoch ms, appended by datagen at send time — this is what rtracker uses for latency).

Preprocessing: merged per-day files sorted by timestamp; dropna on all numeric fields (REQUIRED — NebulaStream has no nullable type support and crashes with `'' is not a supported double value` on empty cells); separator changed `;`→`,`; added timestampParsed column.

Important property: sensors report every ~2-3 min, but the benchmark replays the archive at 100k+ rec/s, so event time advances far faster than wall-clock. Event-time windows close almost immediately in real time regardless of configured window size — this is a property of replay benchmarks, not a bug, and should be documented as such in the thesis (CPU/network load is real, state-backend load is not representative).

**Why:** the dropna requirement and the replay-compresses-event-time property are both non-obvious and were confirmed the hard way; the latter affects how window-size experiments should be interpreted.
**How to apply:** when discussing window-size tuning or state-backend load, flag that state size will look small regardless of window config — because of replay compression, not because the windows are ineffective.
