"""Shared helpers for sensor decoders.

A decoder turns one decoded ROS 2 message into zero or more table rows (plain
dicts matching the table's Arrow schema). Decoders never see raw bytes; the
reader has already turned CDR into Python objects.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from drivelake.ingest.reader import LogMessage

Row = dict[str, Any]
Decoder = Callable[[LogMessage, str], list[Row]]


def header_time_ns(message: Any) -> int:
    """Capture time from ``header.stamp`` in nanoseconds since the Unix epoch."""
    stamp = message.header.stamp
    return int(stamp.sec) * 1_000_000_000 + int(stamp.nanosec)


def common_fields(msg: LogMessage, recording_id: str) -> Row:
    """Identity and timing columns shared by every sensor table.

    A zero ``header.stamp`` means the publisher never set it, which is common
    with misconfigured drivers. In that case the recorder's log time is the
    best estimate of capture time.
    """
    sensor_ns = header_time_ns(msg.message) or msg.log_time_ns
    return {
        "recording_id": recording_id,
        "topic": msg.topic,
        "sensor_id": msg.message.header.frame_id or msg.topic,
        "sequence": msg.sequence,
        "sensor_time_ns": sensor_ns,
        "log_time_ns": msg.log_time_ns,
        "event_time": sensor_ns // 1_000,  # microseconds, see drivelake.schemas
    }
