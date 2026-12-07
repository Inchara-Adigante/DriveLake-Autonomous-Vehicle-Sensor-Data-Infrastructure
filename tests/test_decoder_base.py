from types import SimpleNamespace as NS

from drivelake.ingest.decoders import common_fields, header_time_ns
from drivelake.ingest.reader import LogMessage


def _msg(sec, nanosec, frame_id="CAM_FRONT", log_time_ns=5_000_000_123):
    ros = NS(header=NS(stamp=NS(sec=sec, nanosec=nanosec), frame_id=frame_id))
    return LogMessage("/cam", "sensor_msgs/msg/CompressedImage", log_time_ns, 0, 7, 10, ros)


def test_header_time_combines_seconds_and_nanoseconds():
    assert header_time_ns(_msg(5, 42).message) == 5_000_000_042


def test_common_fields_use_header_stamp_and_frame_id():
    row = common_fields(_msg(5, 42), "rec-1")
    assert row["recording_id"] == "rec-1"
    assert row["sensor_id"] == "CAM_FRONT"
    assert row["sequence"] == 7
    assert row["sensor_time_ns"] == 5_000_000_042
    assert row["event_time"] == 5_000_000


def test_missing_stamp_falls_back_to_log_time():
    row = common_fields(_msg(0, 0, frame_id=""), "rec-1")
    assert row["sensor_time_ns"] == 5_000_000_123
    assert row["sensor_id"] == "/cam"
