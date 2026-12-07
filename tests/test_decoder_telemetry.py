from drivelake.ingest.decoders import DECODERS, decoder_for
from drivelake.ingest.reader import McapLogReader
from drivelake.sensors import SENSOR_TYPES


def test_every_sensor_table_has_a_registered_decoder():
    assert set(DECODERS) == {s.table for s in SENSOR_TYPES}


def test_telemetry_rows_from_drive_log(drive_log):
    path, _ = drive_log
    msg = next(McapLogReader(path).iter_messages(topics=["/vehicle/state"]))
    [row] = decoder_for("telemetry")(msg, "rec-1")
    assert 6 < row["speed_mps"] < 14
    assert 0 <= row["throttle"] <= 1 and 0 <= row["brake"] <= 1
    assert row["gear"] == 3
