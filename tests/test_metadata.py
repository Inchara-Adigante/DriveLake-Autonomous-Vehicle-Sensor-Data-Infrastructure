import hashlib
from pathlib import Path

from drivelake.ingest.metadata import MetadataCollector, file_sha256, make_recording_id
from drivelake.ingest.reader import LogMessage, LogSummary, TopicInfo


def _summary(metadata=None):
    return LogSummary(
        path=Path("x.mcap"),
        size_bytes=1,
        profile="ros2",
        start_ns=1_768_485_600_000_000_000,  # 2026-01-15T14:00:00Z
        end_ns=1_768_485_610_000_000_000,
        message_count=0,
        topics={"/lidar": TopicInfo("/lidar", "sensor_msgs/msg/PointCloud2", "cdr", 0)},
        metadata=metadata or {},
    )


def _feed(collector, sensor_times_ms, latency_ms=10):
    for i, t in enumerate(sensor_times_ms):
        sensor_ns = int(t * 1e6)
        msg = LogMessage("/lidar", "", sensor_ns + latency_ms * 1_000_000, 0, i, 100, None)
        collector.observe(msg, sensor_ns, "LIDAR_TOP")


def test_file_sha256_matches_hashlib(tmp_path):
    p = tmp_path / "f.bin"
    p.write_bytes(b"drivelake" * 1000)
    assert file_sha256(p, chunk_size=7) == hashlib.sha256(p.read_bytes()).hexdigest()


def test_recording_id_is_readable_and_deterministic():
    summary = _summary({"recording_info": {"vehicle_id": "DL Test/01"}})
    assert make_recording_id(summary, "abcdef0123456789") == "dl-test-01_20260115T140000Z_abcdef01"


def test_recording_id_without_vehicle():
    assert make_recording_id(_summary(), "ff" * 32).startswith("unknown-vehicle_")


def test_topic_stats_measure_rate_gaps_and_latency():
    c = MetadataCollector("rec-1", _summary(), {"/lidar": "lidar"})
    # 20 Hz stream (50 ms period) with one missing sweep between 200 and 300 ms
    _feed(c, [0, 50, 100, 150, 200, 300, 350, 400], latency_ms=12)
    [stats] = c.topic_stats()
    assert stats.message_count == 8
    assert stats.median_period_ms == 50
    assert stats.max_gap_ms == 100
    assert stats.gap_count == 1
    assert stats.latency_p50_ms == 12
    assert stats.sensor_id == "LIDAR_TOP"
    assert abs(stats.rate_hz - 7 / 0.4) < 1e-9


def test_out_of_order_stamps_are_counted():
    c = MetadataCollector("rec-1", _summary(), {})
    _feed(c, [0, 50, 40, 100])
    [stats] = c.topic_stats()
    assert stats.out_of_order_count == 1
    assert stats.median_period_ms == 40  # periods are measured on sorted times


def test_empty_topic_has_no_rate():
    [stats] = MetadataCollector("rec-1", _summary(), {}).topic_stats()
    assert stats.message_count == 0 and stats.rate_hz is None


def test_recording_row_flattens_source_metadata():
    c = MetadataCollector("rec-1", _summary({"recording_info": {"vehicle_id": "v1"}}), {})
    row = c.recording_row("ab" * 32, {"lidar": 5}, 0, ["/tf"])
    assert row["vehicle_id"] == "v1"
    assert row["duration_s"] == 10
    assert ("recording_info.vehicle_id", "v1") in row["source_metadata"]
    assert row["rows_per_table"] == [("lidar", 5)]
