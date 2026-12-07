from types import SimpleNamespace as NS

from drivelake.ingest.decoders import decoder_for
from drivelake.ingest.reader import LogMessage, McapLogReader


def _scan(detections):
    header = NS(stamp=NS(sec=1, nanosec=0), frame_id="RADAR_FRONT")
    return LogMessage("/radar", "drivelake_msgs/msg/RadarScan", 1, 1, 0, 0,
                      NS(header=header, detections=detections))  # fmt: skip


def test_one_row_per_detection():
    det = NS(range_m=10.0, azimuth_rad=0.1, elevation_rad=0.0, range_rate_mps=-1.0, rcs_dbsm=5.0)
    rows = decoder_for("radar")(_scan([det, det]), "rec-1")
    assert [r["detection_index"] for r in rows] == [0, 1]
    assert rows[1]["range_m"] == 10.0


def test_empty_scan_produces_no_rows():
    assert decoder_for("radar")(_scan([]), "rec-1") == []


def test_radar_rows_from_drive_log(drive_log):
    path, _ = drive_log
    msg = next(McapLogReader(path).iter_messages(topics=["/sensors/radar/front/detections"]))
    rows = decoder_for("radar")(msg, "rec-1")
    assert len(rows) >= 3  # three tracked objects, at least one detection each
    assert all(0 < r["range_m"] < 100 for r in rows)
