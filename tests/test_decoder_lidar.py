from types import SimpleNamespace as NS

import numpy as np
import pytest

from drivelake.ingest.decoders import decoder_for
from drivelake.ingest.decoders.lidar import PointCloudError, point_cloud_to_columns
from drivelake.ingest.reader import McapLogReader


def _field(name, offset, datatype=7):
    return NS(name=name, offset=offset, datatype=datatype, count=1)


def _cloud(points, fields, point_step, height=1, row_step=None, dense=True, big=False):
    width = len(points) // height
    return NS(
        fields=fields,
        point_step=point_step,
        width=width,
        height=height,
        row_step=row_step or width * point_step,
        is_bigendian=big,
        is_dense=dense,
        data=points.tobytes(),
    )


def test_unpacks_padded_layout_with_extra_fields():
    # x, y, z float32, 4 bytes padding, intensity float32, ring uint16, 2 bytes padding
    dtype = np.dtype(
        {
            "names": ["x", "y", "z", "intensity", "ring"],
            "formats": ["<f4", "<f4", "<f4", "<f4", "<u2"],
            "offsets": [0, 4, 8, 16, 20],
            "itemsize": 24,
        }
    )
    pts = np.zeros(3, dtype=dtype)
    pts["x"], pts["ring"] = [1, 2, 3], [0, 1, 2]
    fields = [_field("x", 0), _field("y", 4), _field("z", 8), _field("intensity", 16),
              _field("ring", 20, datatype=4)]  # fmt: skip
    cols = point_cloud_to_columns(_cloud(pts, fields, 24))
    assert cols["x"].tolist() == [1, 2, 3]
    assert cols["ring"].tolist() == [0, 1, 2]


def test_handles_big_endian_float64():
    pts = np.array([(1.5, -2.0, 0.25)], dtype=[("x", ">f8"), ("y", ">f8"), ("z", ">f8")])
    fields = [_field("x", 0, 8), _field("y", 8, 8), _field("z", 16, 8)]
    cols = point_cloud_to_columns(_cloud(pts, fields, 24, big=True))
    assert cols["y"].tolist() == [-2.0]


def test_non_dense_cloud_drops_nan_points():
    pts = np.array(
        [(1, 1, 1), (np.nan, 0, 0), (2, 2, 2)], dtype=[("x", "<f4"), ("y", "<f4"), ("z", "<f4")]
    )
    fields = [_field("x", 0), _field("y", 4), _field("z", 8)]
    cols = point_cloud_to_columns(_cloud(pts, fields, 12, dense=False))
    assert cols["x"].tolist() == [1, 2]


def test_missing_xyz_is_an_error():
    pts = np.zeros(2, dtype=[("x", "<f4"), ("y", "<f4")])
    with pytest.raises(PointCloudError, match="'z'"):
        point_cloud_to_columns(_cloud(pts, [_field("x", 0), _field("y", 4)], 8))


def test_truncated_data_is_an_error():
    pts = np.zeros(4, dtype=[("x", "<f4"), ("y", "<f4"), ("z", "<f4")])
    cloud = _cloud(pts, [_field("x", 0), _field("y", 4), _field("z", 8)], 12)
    cloud.data = cloud.data[:20]
    with pytest.raises(PointCloudError, match="expected 48"):
        point_cloud_to_columns(cloud)


def test_lidar_rows_from_drive_log(drive_log, small_config):
    path, _ = drive_log
    msg = next(McapLogReader(path).iter_messages(topics=["/sensors/lidar/top/points"]))
    [row] = decoder_for("lidar")(msg, "rec-1")
    assert row["num_points"] == small_config.lidar_points
    assert len(row["x"]) == len(row["intensity"]) == small_config.lidar_points
    ranges = np.sqrt(row["x"] ** 2 + row["y"] ** 2 + row["z"] ** 2)
    assert ranges.min() > 0 and ranges.max() < 100
