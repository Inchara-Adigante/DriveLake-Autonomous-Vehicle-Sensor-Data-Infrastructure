"""IMU decoder for ``sensor_msgs/msg/Imu``.

Orientation, angular velocity and linear acceleration are flattened into
scalar columns. Covariance matrices are not stored: most drivers publish them
as constants (or all zeros), so they belong in sensor calibration metadata
rather than in every 100 Hz row.
"""

from __future__ import annotations

from drivelake.ingest.decoders import Row, common_fields, register
from drivelake.ingest.reader import LogMessage


@register("imu")
def decode_imu(msg: LogMessage, recording_id: str) -> list[Row]:
    m = msg.message
    row = common_fields(msg, recording_id)
    row.update(
        orientation_x=m.orientation.x,
        orientation_y=m.orientation.y,
        orientation_z=m.orientation.z,
        orientation_w=m.orientation.w,
        angular_velocity_x=m.angular_velocity.x,
        angular_velocity_y=m.angular_velocity.y,
        angular_velocity_z=m.angular_velocity.z,
        linear_acceleration_x=m.linear_acceleration.x,
        linear_acceleration_y=m.linear_acceleration.y,
        linear_acceleration_z=m.linear_acceleration.z,
    )
    return [row]
