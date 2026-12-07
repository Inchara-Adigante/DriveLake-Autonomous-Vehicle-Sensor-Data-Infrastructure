import pytest
from mcap.writer import Writer as RawMcapWriter

from drivelake import msgdefs
from drivelake.ingest.reader import McapLogReader


def test_summary_lists_topics_and_counts(drive_log):
    path, generated = drive_log
    summary = McapLogReader(path).summary()
    assert summary.profile == "ros2"
    assert summary.message_count == generated.total_messages
    for topic, count in generated.messages_per_topic.items():
        assert summary.topics[topic].message_count == count
    assert summary.topics["/sensors/imu"].schema_name == msgdefs.IMU
    assert summary.metadata["recording_info"]["vehicle_id"] == "dl-test-01"
    assert 2.5 < summary.duration_s < 3.1


def test_iter_messages_decodes_in_log_time_order(drive_log):
    path, generated = drive_log
    reader = McapLogReader(path)
    messages = list(reader.iter_messages())
    assert len(messages) == generated.total_messages
    assert [m.log_time_ns for m in messages] == sorted(m.log_time_ns for m in messages)
    assert reader.decode_failures == []


def test_iter_messages_filters_by_topic(drive_log):
    path, generated = drive_log
    messages = list(McapLogReader(path).iter_messages(topics=["/sensors/lidar/top/points"]))
    assert len(messages) == generated.messages_per_topic["/sensors/lidar/top/points"]
    assert messages[0].message.header.frame_id == "LIDAR_TOP"


def test_corrupt_message_is_recorded_and_skipped(tmp_path):
    path = tmp_path / "corrupt.mcap"
    with open(path, "wb") as f:
        writer = RawMcapWriter(f)
        writer.start(profile="ros2")
        schema_id = writer.register_schema(
            msgdefs.VEHICLE_STATE, "ros2msg", msgdefs.MSGDEFS[msgdefs.VEHICLE_STATE].encode()
        )
        channel_id = writer.register_channel("/vehicle/state", "cdr", schema_id)
        writer.add_message(channel_id, log_time=1, data=b"\x00\x01", publish_time=1)
        writer.finish()

    errors = []
    reader = McapLogReader(path)
    assert list(reader.iter_messages(on_error=errors.append)) == []
    assert len(reader.decode_failures) == 1
    assert errors[0].topic == "/vehicle/state"


def test_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        McapLogReader(tmp_path / "nope.mcap")
