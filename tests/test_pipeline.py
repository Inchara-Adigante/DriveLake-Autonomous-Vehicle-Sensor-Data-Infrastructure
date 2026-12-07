import json

import duckdb
import pyarrow.dataset as ds
import pytest

from drivelake.ingest import pipeline
from drivelake.ingest.pipeline import ingest_recording


@pytest.fixture(scope="module")
def ingested(drive_log, tmp_path_factory):
    path, generated = drive_log
    out = tmp_path_factory.mktemp("lake")
    return ingest_recording(path, out), out, generated


def _read(out, table):
    return ds.dataset(out / table, format="parquet", partitioning="hive").to_table()


def test_every_message_becomes_rows(ingested):
    result, out, generated = ingested
    counts = generated.messages_per_topic
    assert result.messages_decoded == generated.total_messages
    assert result.rows_per_table["lidar"] == counts["/sensors/lidar/top/points"]
    assert result.rows_per_table["camera"] == (
        counts["/sensors/camera/front/compressed"] + counts["/sensors/camera/rear/compressed"]
    )
    assert result.rows_per_table["imu"] == counts["/sensors/imu"]
    assert result.rows_per_table["radar"] >= 3 * counts["/sensors/radar/front/detections"]
    assert _read(out, "telemetry").num_rows == counts["/vehicle/state"]
    assert result.decode_failures == [] and result.unmapped_topics == []


def test_recording_id_is_a_hive_partition(ingested):
    result, out, _ = ingested
    assert set(_read(out, "imu").column("recording_id").to_pylist()) == {result.recording_id}
    assert result.recording_id.startswith("dl-test-01_20260115T140000Z_")


def test_metadata_tables_are_written(ingested):
    result, out, generated = ingested
    [rec] = _read(out, "recordings").to_pylist()
    assert rec["message_count"] == generated.total_messages
    assert dict(rec["rows_per_table"])["lidar"] == result.rows_per_table["lidar"]
    stats = {r["topic"]: r for r in _read(out, "topic_stats").to_pylist()}
    imu = stats["/sensors/imu"]
    assert 95 < imu["rate_hz"] < 105
    assert 0 < imu["latency_p50_ms"] < 5


def test_manifest_is_written(ingested):
    result, out, _ = ingested
    manifest = json.loads((out / "_manifests" / f"{result.recording_id}.json").read_text())
    assert manifest["rows_per_table"] == result.rows_per_table
    assert manifest["throughput_mb_s"] > 0


def test_output_is_queryable_with_duckdb(ingested):
    _, out, _ = ingested
    avg_speed = duckdb.sql(
        f"SELECT avg(speed_mps) FROM read_parquet('{out}/telemetry/*/*.parquet')"
    ).fetchall()[0][0]
    assert 8 < avg_speed < 12


def test_reingesting_is_idempotent(drive_log, tmp_path):
    path, _ = drive_log
    first = ingest_recording(path, tmp_path)
    second = ingest_recording(path, tmp_path)
    assert first.recording_id == second.recording_id
    assert _read(tmp_path, "lidar").num_rows == first.rows_per_table["lidar"]


def test_failure_mid_ingest_leaves_no_output(drive_log, tmp_path, monkeypatch):
    path, _ = drive_log

    def explode(table):
        raise RuntimeError("disk full")

    monkeypatch.setattr(pipeline.ParquetSink, "_flush", lambda self, table: explode(table))
    with pytest.raises(RuntimeError, match="disk full"):
        ingest_recording(path, tmp_path, batch_rows={"imu": 1})
    assert list(tmp_path.iterdir()) == []
