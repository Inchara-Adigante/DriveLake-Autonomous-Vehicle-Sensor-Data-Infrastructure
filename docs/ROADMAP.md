# DriveLake Roadmap

DriveLake is built in five phases. Each phase ends with working code, tests,
and a short write-up of what it adds.

| Phase | Theme | Status |
|---|---|---|
| 1 | Ingestion foundation: MCAP → Parquet | ✅ Done |
| 2 | Timestamp synchronization and schema validation | ⏳ Next |
| 3 | Iceberg data lake on S3 | ⏳ Planned |
| 4 | Compaction, metadata index, versioned contracts, reprocessing | ⏳ Planned |
| 5 | Benchmarks, real dataset, documentation | ⏳ Planned |

---

## Phase 1: Ingestion foundation ✅

Design notes and results: [phase-1-ingestion.md](phase-1-ingestion.md)

Turn a ROS 2 MCAP drive log into one Parquet table per sensor type.

- ROS 2 message definitions for camera, lidar, radar, IMU and vehicle telemetry
- Synthetic drive log generator (realistic rates, latency, clock offsets, dropped frames)
- Streaming MCAP reader that decodes ROS 2 (CDR) messages and survives corrupt ones
- One decoder per sensor type, producing flat rows
- Arrow schemas for every output table
- Batched, zstd-compressed Parquet writer with Hive-style recording partitions
- Recording metadata extraction: duration, per-topic rates, gaps, latency
- `drivelake` command-line tool: `generate-sample`, `inspect`, `ingest`
- Tests and GitHub Actions CI

## Phase 2: Synchronization and validation

- Align camera, radar, IMU and telemetry to each lidar sweep (nearest match within a tolerance)
- Interpolate high-rate signals (IMU, telemetry) at the lidar timestamp
- Measure sync error (p50/p99) and match rate per sensor
- Data contracts: required fields, value ranges, monotonic timestamps
- Quarantine table for records that fail validation, with the reason
- Data quality report per recording

## Phase 3: Iceberg data lake on S3

- PyIceberg catalog (SQL catalog locally, S3 warehouse via MinIO and AWS)
- One Iceberg table per sensor plus a synced `frames` table
- Time-based partitioning (day / hour of event time) and sort order
- Idempotent loads keyed by recording ID
- Query examples with DuckDB

## Phase 4: Lake operations

- Small-file compaction per partition
- Recording-level metadata index for fast lookups
- Versioned data contracts (v1 → v2) with Iceberg schema evolution
- Reprocessing a single recording with partition overwrite
- Snapshot time travel and rollback

## Phase 5: Benchmarks and real data

- Ingest a public AV dataset converted to MCAP
- Benchmark ingest throughput, query latency and data scanned before/after partitioning and compaction
- Architecture diagram, failure-mode write-up and final README
