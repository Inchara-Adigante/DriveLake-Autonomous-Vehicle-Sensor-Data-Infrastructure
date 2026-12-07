"""Lidar decoder for ``sensor_msgs/msg/PointCloud2``.

PointCloud2 is self-describing: ``fields`` lists each attribute's name, byte
offset and type, and ``point_step`` is the size of one point. Real lidar
drivers use very different layouts (padding, ``ring`` and ``time`` fields,
float64 coordinates), so the decoder builds a numpy dtype from the field list
instead of assuming one layout.
"""

from __future__ import annotations

import numpy as np

from drivelake.ingest.decoders import Row, common_fields, register
from drivelake.ingest.reader import LogMessage

# sensor_msgs/PointField datatype constants -> numpy type codes
_POINTFIELD_DTYPES = {1: "i1", 2: "u1", 3: "i2", 4: "u2", 5: "i4", 6: "u4", 7: "f4", 8: "f8"}


class PointCloudError(ValueError):
    """The PointCloud2 message cannot be interpreted."""


def point_cloud_to_columns(cloud) -> dict[str, np.ndarray]:
    """Unpack a PointCloud2 message into one float32 array per field."""
    endian = ">" if cloud.is_bigendian else "<"
    names, formats, offsets = [], [], []
    for f in cloud.fields:
        if f.datatype not in _POINTFIELD_DTYPES:
            raise PointCloudError(f"unsupported PointField datatype {f.datatype} for {f.name!r}")
        names.append(f.name)
        formats.append(endian + _POINTFIELD_DTYPES[f.datatype])
        offsets.append(f.offset)
    for required in ("x", "y", "z"):
        if required not in names:
            raise PointCloudError(f"point cloud has no {required!r} field")

    num_points = int(cloud.width) * int(cloud.height)
    dtype = np.dtype(
        {"names": names, "formats": formats, "offsets": offsets, "itemsize": cloud.point_step}
    )
    data = bytes(cloud.data)
    if cloud.height > 1 and cloud.row_step != cloud.width * cloud.point_step:
        # Rows are padded: drop the padding at the end of every row.
        rows = np.frombuffer(data, dtype=np.uint8).reshape(cloud.height, cloud.row_step)
        data = rows[:, : cloud.width * cloud.point_step].tobytes()
    expected = num_points * cloud.point_step
    if len(data) < expected:
        raise PointCloudError(f"point cloud data is {len(data)} bytes, expected {expected}")

    points = np.frombuffer(data, dtype=dtype, count=num_points)
    columns = {name: points[name].astype(np.float32) for name in names}
    if not cloud.is_dense:
        # Non-dense clouds mark missing returns with NaN coordinates.
        valid = np.isfinite(columns["x"]) & np.isfinite(columns["y"]) & np.isfinite(columns["z"])
        columns = {name: values[valid] for name, values in columns.items()}
    return columns


@register("lidar")
def decode_lidar(msg: LogMessage, recording_id: str) -> list[Row]:
    columns = point_cloud_to_columns(msg.message)
    row = common_fields(msg, recording_id)
    row.update(
        num_points=int(columns["x"].size),
        x=columns["x"],
        y=columns["y"],
        z=columns["z"],
        intensity=columns.get("intensity"),
    )
    return [row]
