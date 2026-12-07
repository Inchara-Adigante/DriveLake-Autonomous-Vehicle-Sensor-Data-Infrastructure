# DriveLake

[![CI](https://github.com/Inchara-Adigante/DriveLake-Autonomous-Vehicle-Sensor-Data-Infrastructure/actions/workflows/ci.yml/badge.svg)](https://github.com/Inchara-Adigante/DriveLake-Autonomous-Vehicle-Sensor-Data-Infrastructure/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12%20%7C%203.13-blue)
![ROS 2](https://img.shields.io/badge/ROS%202-MCAP-22314E)
![Apache Arrow](https://img.shields.io/badge/Apache%20Arrow-Parquet-orange)
![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-planned-lightgrey)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**Autonomous vehicle sensor data infrastructure.** DriveLake turns raw ROS 2 drive
logs (MCAP) from camera, lidar, radar, IMU and vehicle telemetry into structured,
query-ready Parquet tables, and (in later phases) a synchronized, validated
Apache Iceberg data lake on S3.

| Phase | Theme | Status |
|---|---|---|
| 1 | Ingestion foundation: MCAP → Parquet | ✅ Done |
| 2 | Timestamp synchronization and schema validation | ⏳ Next |
| 3 | Iceberg data lake on S3 | ⏳ Planned |
| 4 | Compaction, metadata index, versioned contracts, reprocessing | ⏳ Planned |
| 5 | Benchmarks, real dataset, documentation | ⏳ Planned |

Full plan: [docs/ROADMAP.md](docs/ROADMAP.md) · Phase 1 design notes: [docs/phase-1-ingestion.md](docs/phase-1-ingestion.md)

## How it works (phase 1)

```
 drive.mcap ──► McapLogReader ──► per-sensor decoders ──► ParquetSink ──► <table>/recording_id=<id>/part-00000.parquet
 (ROS 2, CDR)   summary + CDR      camera · lidar · radar    batched, zstd,     camera, lidar, radar, imu, telemetry
                decoding           imu · telemetry           atomic commit      recordings, topic_stats
                     │                                            ▲
                     └──────────► MetadataCollector ──────────────┘
                                  rates, gaps, latency, checksum
```

- **Reads any ROS 2 MCAP log.** Topics are mapped to tables by message type
  (`sensor_msgs/msg/PointCloud2` → `lidar`), not by topic name, so it works
  with any topic naming scheme. ROS 2 itself does not need to be installed.
- **Never trusts one layout.** The lidar decoder builds its numpy dtype from
  each message's `PointField` list, so padded layouts, extra fields, float64
  and big-endian clouds all work.
- **Survives bad data.** A message that fails to decode is recorded and
  skipped; it does not abort the recording.
- **All-or-nothing writes.** Output is staged and moved into place only when
  the whole recording succeeds, so re-ingesting is idempotent and a crash
  never leaves partial data.
- **Tells you how healthy each sensor stream was.** Observed rate, gaps,
  out-of-order stamps and p50/p99 transport latency per topic.

## Quickstart

```bash
git clone https://github.com/Inchara-Adigante/DriveLake-Autonomous-Vehicle-Sensor-Data-Infrastructure.git
```

```bash
cd DriveLake-Autonomous-Vehicle-Sensor-Data-Infrastructure && python -m venv .venv && source .venv/bin/activate
```

```bash
pip install -e ".[dev]"
```

Generate a 20-second synthetic drive log (two cameras, lidar, radar, IMU, vehicle state):

```bash
drivelake generate-sample --out data/raw/sample.mcap
```

See what is inside without decoding it:

```bash
drivelake inspect data/raw/sample.mcap
```

```
TOPIC                                TYPE                                 COUNT      HZ  TABLE
/sensors/camera/front/compressed     sensor_msgs/msg/CompressedImage        239    12.0  camera
/sensors/camera/rear/compressed      sensor_msgs/msg/CompressedImage        238    11.9  camera
/sensors/imu                         sensor_msgs/msg/Imu                   1999   100.0  imu
/sensors/lidar/top/points            sensor_msgs/msg/PointCloud2            399    20.0  lidar
/sensors/radar/front/detections      drivelake_msgs/msg/RadarScan           258    12.9  radar
/vehicle/state                       drivelake_msgs/msg/VehicleState        998    49.9  telemetry
```

Convert it to Parquet (accepts files or folders of `.mcap` files):

```bash
drivelake ingest data/raw --out data/parquet
```

```
OK      data/raw/sample.mcap -> dl-test-01_20260115T140000Z_277a1a66
        4131 messages in 0.36 s (72.1 MB/s), rows: camera=477, imu=1999, lidar=399, radar=1958, telemetry=998
```

## Output

```
data/parquet/
├── camera/recording_id=<id>/part-00000.parquet       one row per frame (JPEG bytes + size)
├── lidar/recording_id=<id>/part-00000.parquet        one row per sweep (x, y, z, intensity lists)
├── radar/recording_id=<id>/part-00000.parquet        one row per detection
├── imu/recording_id=<id>/part-00000.parquet          one row per sample
├── telemetry/recording_id=<id>/part-00000.parquet    one row per vehicle state message
├── recordings/recording_id=<id>/part-00000.parquet   one row per drive log
├── topic_stats/recording_id=<id>/part-00000.parquet  one row per topic: rate, gaps, latency
└── _manifests/<id>.json                              what the ingest run did
```

Every sensor row carries `recording_id`, `topic`, `sensor_id`, `sequence`,
`sensor_time_ns` (sensor clock), `log_time_ns` (recorder clock) and
`event_time` (microsecond UTC timestamp, used for partitioning in phase 3).

Query it directly with DuckDB:

```sql
SELECT topic, message_count, round(rate_hz, 1) AS rate_hz, gap_count,
       round(latency_p50_ms, 1) AS p50_ms, round(latency_p99_ms, 1) AS p99_ms
FROM read_parquet('data/parquet/topic_stats/*/*.parquet') ORDER BY topic;
```

```
│ topic                            │ message_count │ rate_hz │ gap_count │ p50_ms │ p99_ms │
│ /sensors/camera/front/compressed │           239 │    11.9 │         1 │   34.6 │   51.1 │
│ /sensors/imu                     │          1999 │   100.0 │         1 │    1.5 │    2.6 │
│ /sensors/lidar/top/points        │           399 │    20.0 │         1 │   15.1 │   21.7 │
│ /sensors/radar/front/detections  │           258 │    12.9 │         2 │   12.1 │   17.3 │
```

## Development

```bash
pytest
```

```bash
ruff check . && ruff format --check .
```

CI runs both on Python 3.10–3.13 for every pull request.

## Tech stack

Python · ROS 2 (MCAP, CDR) · PyArrow · Parquet · NumPy · DuckDB · Apache Iceberg and AWS S3 (phase 3)

## License

[MIT](LICENSE)
