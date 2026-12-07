"""Catalog of sensor types and the output table each one feeds.

Topics are matched to tables by ROS 2 message type, not by topic name, so a
drive log with any topic naming scheme (``/cam_front/image``,
``/sensors/camera/front/compressed``, ...) lands in the right table.
"""

from __future__ import annotations

from dataclasses import dataclass

from drivelake import msgdefs


@dataclass(frozen=True)
class SensorType:
    """A kind of sensor and the Parquet table its messages are written to."""

    table: str
    schema_name: str
    description: str


SENSOR_TYPES: tuple[SensorType, ...] = (
    SensorType("camera", msgdefs.COMPRESSED_IMAGE, "Compressed camera frames (JPEG/PNG)"),
    SensorType("lidar", msgdefs.POINT_CLOUD2, "Lidar sweeps as point clouds"),
    SensorType("radar", msgdefs.RADAR_SCAN, "Radar detections, one row per detection"),
    SensorType("imu", msgdefs.IMU, "Inertial measurement unit samples"),
    SensorType("telemetry", msgdefs.VEHICLE_STATE, "Vehicle state from the CAN bus"),
)

TABLE_BY_SCHEMA: dict[str, str] = {s.schema_name: s.table for s in SENSOR_TYPES}

# ROS 2 type names appear in two spellings in the wild: "pkg/msg/Type" (rosbag2)
# and "pkg/Type" (ROS 1 style, also used by some converters). Accept both.
for _sensor in SENSOR_TYPES:
    _pkg, _, _name = _sensor.schema_name.partition("/msg/")
    TABLE_BY_SCHEMA[f"{_pkg}/{_name}"] = _sensor.table


def table_for_schema(schema_name: str) -> str | None:
    """Return the output table for a ROS 2 message type, or None if unsupported."""
    return TABLE_BY_SCHEMA.get(schema_name)
