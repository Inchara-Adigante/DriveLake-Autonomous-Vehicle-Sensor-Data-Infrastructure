"""Per-sensor decoders that turn ROS 2 messages into table rows."""

from __future__ import annotations

from drivelake.ingest.decoders.base import Decoder, Row, common_fields, header_time_ns

DECODERS: dict[str, Decoder] = {}


def register(table: str):
    """Register a decoder function for an output table."""

    def wrap(fn: Decoder) -> Decoder:
        DECODERS[table] = fn
        return fn

    return wrap


def decoder_for(table: str) -> Decoder:
    return DECODERS[table]


# Importing each decoder module registers it. These imports sit below
# register() on purpose: the modules call it at import time.
from drivelake.ingest.decoders import camera, imu, lidar, radar, telemetry  # noqa: E402, F401

__all__ = [
    "DECODERS",
    "Decoder",
    "Row",
    "common_fields",
    "decoder_for",
    "header_time_ns",
    "register",
]
