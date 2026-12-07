import math

from drivelake.ingest.decoders import decoder_for
from drivelake.ingest.reader import McapLogReader


def test_imu_rows_from_drive_log(drive_log):
    path, _ = drive_log
    msg = next(McapLogReader(path).iter_messages(topics=["/sensors/imu"]))
    [row] = decoder_for("imu")(msg, "rec-1")
    assert row["sensor_id"] == "IMU"
    # Gravity dominates vertical acceleration on a level road.
    assert 9.5 < row["linear_acceleration_z"] < 10.1
    # Orientation is a unit quaternion.
    q = [row[f"orientation_{c}"] for c in "xyzw"]
    assert math.isclose(sum(v * v for v in q), 1.0, rel_tol=1e-6)
