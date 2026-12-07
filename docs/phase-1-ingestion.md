# Phase 1: Ingestion foundation

**Goal:** turn one ROS 2 MCAP drive log into one Parquet table per sensor
type, plus metadata describing the recording and the health of every sensor
stream.

## Components

| Module | Responsibility |
|---|---|
| `drivelake.msgdefs` | ROS 2 message definitions (`ros2msg` text) for all five sensor types |
| `drivelake.sensors` | Maps ROS 2 message types to output tables |
| `drivelake.synth` | Synthetic drive log generator for development and tests |
| `drivelake.ingest.reader` | MCAP summary and fault-tolerant CDR decoding |
| `drivelake.ingest.decoders` | One decoder per sensor type: message → rows |
| `drivelake.schemas` | Arrow schemas for every table (schema version 1) |
| `drivelake.ingest.parquet_sink` | Batched Parquet writer with atomic per-recording commits |
| `drivelake.ingest.metadata` | Recording ID, checksum, per-topic rates, gaps and latency |
| `drivelake.ingest.pipeline` | Ties it together, writes a JSON manifest per run |
| `drivelake.cli` | `generate-sample`, `inspect`, `ingest` |

## Design decisions

**Map topics by message type, not topic name.** Every fleet names topics
differently. Message types are standard, so `sensor_msgs/msg/PointCloud2` is
lidar whatever the topic is called. Both `pkg/msg/Type` and `pkg/Type`
spellings are accepted.

**Keep two timestamps.** `sensor_time_ns` comes from `header.stamp` (when
the sensor captured the data, on the sensor's clock); `log_time_ns` is when
the recorder received it. Synchronization in phase 2 must use sensor time:
log time includes transport latency, which differs by sensor (about 2 ms for
IMU, about 35 ms for cameras in the sample log). Keeping both also makes
latency measurable.

**Nanosecond integers plus a microsecond timestamp.** Iceberg format v2
timestamps are microsecond precision. The `*_ns` integer columns keep full
precision for synchronization, and `event_time` is the partition column for
phase 3.

**Lidar as parallel lists, radar as one row per detection.** A sweep is
always loaded whole, so one row per sweep with `x`, `y`, `z`, `intensity`
lists keeps reads simple and loads straight into numpy. Radar detections are
small and often filtered individually (`WHERE range_m < 30`), so they are
flattened.

**Decode PointCloud2 from its own field list.** Real lidar drivers pad
points, add `ring` and `time` fields, or use float64. The decoder builds a
numpy dtype from the message's `fields`, `point_step` and `row_step`, and
drops NaN returns from non-dense clouds.

**Per-column Parquet encodings.** Dictionary encoding helps repetitive
columns (IDs, topics) but bloats high-entropy floats. Float columns use
`BYTE_STREAM_SPLIT` instead, and JPEG bytes use neither. See results below.

**All-or-nothing commits.** Files are written to `_staging/<id>/` and moved
into place only when the whole recording succeeds. A failed ingest leaves
nothing behind, and re-ingesting a recording replaces its previous output.

**Deterministic recording IDs.** `<vehicle>_<UTC start>_<sha256 prefix>`,
e.g. `dl-test-01_20260115T140000Z_277a1a66`. The same file always gets the
same ID, which makes reloads idempotent and is the key for Iceberg partition
overwrites in phase 4.

## Synthetic drive log

The generator produces a log with the problems real logs have, so later
phases have something to solve:

| Stream | Rate | Clock offset | Latency (mean ± jitter) | Drop rate |
|---|---|---|---|---|
| Front camera | 12 Hz | 0 ms | 35 ± 8 ms | 1% |
| Rear camera | 12 Hz | +3 ms | 35 ± 8 ms | 1% |
| Lidar | 20 Hz | 0 ms | 15 ± 3 ms | 0.5% |
| Radar | 13 Hz | −2 ms | 10 ± 2 ms | 1% |
| IMU | 100 Hz | +0.5 ms | 2 ± 0.5 ms | 0.1% |
| Vehicle state | 50 Hz | 0 ms | 5 ± 1 ms | 0.2% |

IMU and vehicle state follow one shared trajectory, and radar detections
(and a surface in the lidar sweep) track the same objects over time.

## Results (20 s sample log, seed 7)

Measured on the default sample (`drivelake generate-sample`), single
process, in a cloud dev container. Synthetic intensity values are uniformly
random and therefore incompressible, so real lidar data should compress
better than this.

| Metric | Value |
|---|---|
| Input | 25.7 MB MCAP, 4,131 messages, 6 topics |
| Rows written | camera 477 · lidar 399 · radar 1,958 · IMU 1,999 · telemetry 998 |
| Ingest time | 0.36 s (≈72 MB/s) |
| Decode failures | 0 |
| Lidar table, default Parquet encodings | 36.9 MB |
| Lidar table, per-column encodings | 17.6 MB (**−52%**) |

**The metadata check works.** The gaps found in `topic_stats` match the
frames the generator dropped, topic by topic (front camera 1, rear camera 2,
IMU 1, lidar 1, radar 2, vehicle state 2). Measured p50 latency matches the
configured latency minus each sensor's clock offset (e.g. rear camera
35 − 3 ≈ 31.9 ms, radar 10 + 2 ≈ 12.1 ms).

## Not in phase 1

- Cross-sensor synchronization and data contracts (phase 2)
- Iceberg tables, S3 and time partitioning (phase 3)
- Images are stored inline in the camera table. Storing them as separate
  objects with a URI column is an option to evaluate in phase 3.
