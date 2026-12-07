"""Vehicle telemetry decoder for ``drivelake_msgs/msg/VehicleState``.

Vehicle state (speed, steering, pedals, gear) usually comes off the CAN bus
through a bridge node that republishes it as a ROS 2 message.
"""

from __future__ import annotations

from drivelake.ingest.decoders import Row, common_fields, register
from drivelake.ingest.reader import LogMessage


@register("telemetry")
def decode_telemetry(msg: LogMessage, recording_id: str) -> list[Row]:
    m = msg.message
    row = common_fields(msg, recording_id)
    row.update(
        speed_mps=m.speed_mps,
        steering_angle_rad=m.steering_angle_rad,
        throttle=m.throttle,
        brake=m.brake,
        gear=m.gear,
    )
    return [row]
