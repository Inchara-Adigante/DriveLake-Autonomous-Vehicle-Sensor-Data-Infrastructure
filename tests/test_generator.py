from mcap.reader import make_reader

from drivelake.synth import GenerationConfig, generate_drive_log


def test_generator_writes_every_stream(drive_log, small_config):
    path, summary = drive_log
    assert path.exists()
    assert set(summary.messages_per_topic) == {s.topic for s in small_config.streams}


def test_message_counts_match_sensor_rates(drive_log, small_config):
    _, summary = drive_log
    for stream in small_config.streams:
        expected = stream.rate_hz * small_config.duration_s
        written = summary.messages_per_topic[stream.topic]
        assert 0.9 * expected <= written <= expected


def test_messages_are_written_in_log_time_order(drive_log):
    path, _ = drive_log
    with open(path, "rb") as f:
        log_times = [m.log_time for _, _, m in make_reader(f).iter_messages(log_time_order=False)]
    assert log_times == sorted(log_times)


def test_recording_metadata_is_embedded(drive_log, small_config):
    path, _ = drive_log
    with open(path, "rb") as f:
        records = {m.name: m.metadata for m in make_reader(f).iter_metadata()}
    assert records["recording_info"]["vehicle_id"] == small_config.vehicle_id


def test_same_seed_produces_identical_files(tmp_path):
    cfg = GenerationConfig(duration_s=1.0, lidar_points=128, image_size=(32, 18), seed=3)
    a = generate_drive_log(tmp_path / "a.mcap", cfg)
    b = generate_drive_log(tmp_path / "b.mcap", cfg)
    assert a.path.read_bytes() == b.path.read_bytes()
