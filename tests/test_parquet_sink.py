import numpy as np
import pyarrow.parquet as pq
import pytest

from drivelake.ingest.parquet_sink import ParquetSink, rows_to_table
from drivelake.schemas import schema_for


def _row(i, **extra):
    t = 1_700_000_000_000_000_000 + i * 10_000_000
    return {
        "recording_id": "rec-1",
        "topic": "/t",
        "sensor_id": "S",
        "sequence": i,
        "sensor_time_ns": t,
        "log_time_ns": t + 1000,
        "event_time": t // 1000,
        **extra,
    }


def _telemetry(i):
    return _row(i, speed_mps=10.0, steering_angle_rad=0.0, throttle=0.1, brake=0.0, gear=3)


def _lidar(i, n):
    pts = np.arange(n, dtype=np.float32)
    return _row(i, num_points=n, x=pts, y=pts, z=pts, intensity=None)


def test_rows_to_table_builds_list_columns_from_numpy():
    table = rows_to_table([_lidar(0, 3), _lidar(1, 2)], schema_for("lidar"))
    assert table.column("x").to_pylist() == [[0, 1, 2], [0, 1]]
    assert table.column("intensity").null_count == 2


def test_writes_hive_partitioned_files_in_batches(tmp_path):
    sink = ParquetSink(tmp_path, "rec-1", batch_rows={"telemetry": 4})
    for i in range(10):
        sink.add("telemetry", [_telemetry(i)])
    result = sink.commit()

    out = result.tables["telemetry"]
    assert out.path == tmp_path / "telemetry" / "recording_id=rec-1" / "part-00000.parquet"
    assert out.rows == 10
    assert out.row_groups == 3  # 4 + 4 + 2
    meta = pq.ParquetFile(out.path).metadata
    assert meta.num_rows == 10 and meta.num_row_groups == 3
    assert meta.row_group(0).column(0).compression == "ZSTD"
    assert not (tmp_path / "_staging").exists()


def test_nothing_is_visible_before_commit_and_abort_discards(tmp_path):
    sink = ParquetSink(tmp_path, "rec-1", batch_rows={"telemetry": 1})
    sink.add("telemetry", [_telemetry(0)])
    assert not (tmp_path / "telemetry").exists()
    sink.abort()
    assert not (tmp_path / "telemetry").exists()
    assert not (tmp_path / "_staging").exists()
    with pytest.raises(RuntimeError):
        sink.add("telemetry", [_telemetry(1)])


def test_recommitting_a_recording_replaces_its_output(tmp_path):
    for n in (5, 2):
        sink = ParquetSink(tmp_path, "rec-1")
        sink.add("telemetry", [_telemetry(i) for i in range(n)])
        sink.commit()
    files = list((tmp_path / "telemetry").rglob("*.parquet"))
    assert len(files) == 1
    assert pq.read_metadata(files[0]).num_rows == 2


def test_schema_version_is_stored_in_file_metadata(tmp_path):
    sink = ParquetSink(tmp_path, "rec-1")
    sink.add("telemetry", [_telemetry(0)])
    path = sink.commit().tables["telemetry"].path
    assert pq.read_schema(path).metadata[b"drivelake.schema_version"] == b"1"


def test_float_columns_use_byte_stream_split_and_images_skip_dictionary():
    from drivelake.ingest.parquet_sink import column_encodings

    dictionary, split = column_encodings(schema_for("lidar"))
    assert "x.list.element" in split and "x.list.element" not in dictionary
    assert "recording_id" in dictionary
    dictionary, split = column_encodings(schema_for("camera"))
    assert "image" not in dictionary and "image" not in split


def test_lidar_file_uses_byte_stream_split(tmp_path):
    sink = ParquetSink(tmp_path, "rec-1")
    sink.add("lidar", [_lidar(0, 100)])
    path = sink.commit().tables["lidar"].path
    meta = pq.ParquetFile(path).metadata.row_group(0)
    x = next(meta.column(i) for i in range(meta.num_columns)
             if meta.column(i).path_in_schema == "x.list.element")  # fmt: skip
    assert "BYTE_STREAM_SPLIT" in x.encodings
