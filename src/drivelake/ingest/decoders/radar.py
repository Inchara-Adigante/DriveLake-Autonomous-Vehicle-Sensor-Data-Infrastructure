"""Radar decoder for ``drivelake_msgs/msg/RadarScan``.

Each scan becomes one row per detection, so detections can be filtered and
aggregated with plain SQL (``WHERE range_m < 30``). A scan with no detections
produces no rows; the scan itself is still counted in the recording metadata.
"""

from __future__ import annotations

from drivelake.ingest.decoders import Row, common_fields, register
from drivelake.ingest.reader import LogMessage


@register("radar")
def decode_radar(msg: LogMessage, recording_id: str) -> list[Row]:
    base = common_fields(msg, recording_id)
    rows = []
    for index, det in enumerate(msg.message.detections):
        rows.append(
            {
                **base,
                "detection_index": index,
                "range_m": det.range_m,
                "azimuth_rad": det.azimuth_rad,
                "elevation_rad": det.elevation_rad,
                "range_rate_mps": det.range_rate_mps,
                "rcs_dbsm": det.rcs_dbsm,
            }
        )
    return rows
