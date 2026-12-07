"""Arrow schemas for every DriveLake output table.

Every sensor table starts with the same identity and timing columns:

``recording_id``
    Which drive log the row came from.
``topic`` / ``sensor_id``
    The ROS 2 topic and the sensor's ``frame_id`` (e.g. ``CAM_FRONT``).
``sequence``
    The recorder's per-topic sequence number.
``sensor_time_ns``
    Capture time from the message ``header.stamp``, on the sensor's clock.
``log_time_ns``
    Arrival time at the recorder. ``log_time_ns - sensor_time_ns`` is transport
    latency; synchronization (phase 2) works on ``sensor_time_ns``.
``event_time``
    ``sensor_time_ns`` as a microsecond UTC timestamp. Apache Iceberg format v2
    timestamps are microsecond precision, so this column is what the lake
    partitions on, while the ``*_ns`` columns keep full precision.

Each schema carries its table name and schema version in the Arrow metadata,
so a Parquet file can always say which contract it was written under.
"""

from __future__ import annotations

import pyarrow as pa

SCHEMA_VERSION = "1"

_COMMON_FIELDS = [
    pa.field("recording_id", pa.string(), nullable=False),
    pa.field("topic", pa.string(), nullable=False),
    pa.field("sensor_id", pa.string(), nullable=False),
    pa.field("sequence", pa.int64(), nullable=False),
    pa.field("sensor_time_ns", pa.int64(), nullable=False),
    pa.field("log_time_ns", pa.int64(), nullable=False),
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
]


def _schema(table: str, fields: list[pa.Field]) -> pa.Schema:
    return pa.schema(
        _COMMON_FIELDS + fields,
        metadata={"drivelake.table": table, "drivelake.schema_version": SCHEMA_VERSION},
    )


CAMERA = _schema(
    "camera",
    [
        pa.field("format", pa.string()),
        pa.field("width", pa.int32()),
        pa.field("height", pa.int32()),
        pa.field("size_bytes", pa.int64(), nullable=False),
        pa.field("image", pa.binary(), nullable=False),
    ],
)

# One row per sweep. Points are stored column-wise as parallel lists, which
# compresses far better than a list of structs and loads straight into numpy.
LIDAR = _schema(
    "lidar",
    [
        pa.field("num_points", pa.int32(), nullable=False),
        pa.field("x", pa.list_(pa.float32()), nullable=False),
        pa.field("y", pa.list_(pa.float32()), nullable=False),
        pa.field("z", pa.list_(pa.float32()), nullable=False),
        pa.field("intensity", pa.list_(pa.float32())),
    ],
)

# One row per detection, so detections can be filtered with plain SQL.
RADAR = _schema(
    "radar",
    [
        pa.field("detection_index", pa.int32(), nullable=False),
        pa.field("range_m", pa.float32()),
        pa.field("azimuth_rad", pa.float32()),
        pa.field("elevation_rad", pa.float32()),
        pa.field("range_rate_mps", pa.float32()),
        pa.field("rcs_dbsm", pa.float32()),
    ],
)

IMU = _schema(
    "imu",
    [
        pa.field("orientation_x", pa.float64()),
        pa.field("orientation_y", pa.float64()),
        pa.field("orientation_z", pa.float64()),
        pa.field("orientation_w", pa.float64()),
        pa.field("angular_velocity_x", pa.float64()),
        pa.field("angular_velocity_y", pa.float64()),
        pa.field("angular_velocity_z", pa.float64()),
        pa.field("linear_acceleration_x", pa.float64()),
        pa.field("linear_acceleration_y", pa.float64()),
        pa.field("linear_acceleration_z", pa.float64()),
    ],
)

TELEMETRY = _schema(
    "telemetry",
    [
        pa.field("speed_mps", pa.float32()),
        pa.field("steering_angle_rad", pa.float32()),
        pa.field("throttle", pa.float32()),
        pa.field("brake", pa.float32()),
        pa.field("gear", pa.uint8()),
    ],
)

SENSOR_SCHEMAS: dict[str, pa.Schema] = {
    "camera": CAMERA,
    "lidar": LIDAR,
    "radar": RADAR,
    "imu": IMU,
    "telemetry": TELEMETRY,
}


def schema_for(table: str) -> pa.Schema:
    """Return the Arrow schema for an output table."""
    try:
        return SENSOR_SCHEMAS[table]
    except KeyError:
        raise KeyError(f"unknown table {table!r}; known: {sorted(SENSOR_SCHEMAS)}") from None
