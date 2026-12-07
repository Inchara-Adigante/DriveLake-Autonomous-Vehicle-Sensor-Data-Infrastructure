"""Camera decoder for ``sensor_msgs/msg/CompressedImage``.

Image dimensions are read from the JPEG or PNG header bytes, so ingestion does
not need an image library and never decompresses a frame.
"""

from __future__ import annotations

import struct

from drivelake.ingest.decoders import Row, common_fields, register
from drivelake.ingest.reader import LogMessage

_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
# JPEG start-of-frame markers that carry dimensions (C4, C8 and CC are not SOF).
_JPEG_SOF = {0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF}


def image_size(data: bytes) -> tuple[int, int] | None:
    """Return ``(width, height)`` of a JPEG or PNG image, or None if unknown."""
    if data.startswith(_PNG_SIGNATURE) and len(data) >= 24:
        width, height = struct.unpack(">II", data[16:24])
        return width, height
    if data.startswith(b"\xff\xd8"):
        i = 2
        while i + 9 < len(data):
            if data[i] != 0xFF:
                return None
            marker = data[i + 1]
            if marker == 0xFF:  # fill byte
                i += 1
                continue
            if marker in _JPEG_SOF:
                height, width = struct.unpack(">HH", data[i + 5 : i + 9])
                return width, height
            (segment_length,) = struct.unpack(">H", data[i + 2 : i + 4])
            i += 2 + segment_length
    return None


def _normalise_format(fmt: str) -> str:
    # rosbag2 image_transport writes formats like "rgb8; jpeg compressed bgr8".
    fmt = fmt.lower()
    for known in ("jpeg", "png"):
        if known in fmt:
            return known
    return fmt or "unknown"


@register("camera")
def decode_camera(msg: LogMessage, recording_id: str) -> list[Row]:
    data = bytes(msg.message.data)
    size = image_size(data)
    row = common_fields(msg, recording_id)
    row.update(
        format=_normalise_format(msg.message.format),
        width=size[0] if size else None,
        height=size[1] if size else None,
        size_bytes=len(data),
        image=data,
    )
    return [row]
