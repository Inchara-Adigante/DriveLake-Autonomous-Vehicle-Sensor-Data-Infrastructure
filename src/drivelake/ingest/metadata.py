"""Recording metadata extraction.

Produces two kinds of metadata while a drive log is ingested:

* **Recording metadata**: one record per drive log (ID, source file checksum,
  vehicle, time range, message counts, rows written per table).
* **Topic statistics**: one record per topic, describing how healthy the
  stream was. These numbers show sensor problems before anyone opens the data:

  - ``rate_hz``: observed publish rate (a 20 Hz lidar showing 14 Hz is dropping frames)
  - ``max_gap_ms`` / ``gap_count``: periods longer than 1.5x the median period
  - ``out_of_order_count``: header stamps that go backwards in arrival order
  - ``latency_p50_ms`` / ``latency_p99_ms``: recorder log time minus sensor
    header time. A negative value means the sensor clock runs ahead of the
    recorder clock, a sign of a clock sync problem.

All statistics use the sensor's own ``header.stamp`` timeline.
"""

from __future__ import annotations

import hashlib
import re
from array import array
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from drivelake import __version__
from drivelake.ingest.reader import LogMessage, LogSummary
from drivelake.schemas import SCHEMA_VERSION

GAP_FACTOR = 1.5


def file_sha256(path: str | Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    """SHA-256 of a file, read in chunks so large drive logs fit in memory."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def make_recording_id(summary: LogSummary, sha256: str) -> str:
    """Build a readable, deterministic recording ID.

    Format: ``<vehicle>_<UTC start time>_<first 8 hex of file SHA-256>``,
    e.g. ``dl-test-01_20260115T140000Z_3f9a1c2e``. The same file always gets
    the same ID, which makes re-ingestion idempotent.
    """
    info = summary.metadata.get("recording_info", {})
    vehicle = info.get("vehicle_id") or "unknown-vehicle"
    vehicle = re.sub(r"[^A-Za-z0-9-]+", "-", vehicle).strip("-").lower() or "unknown-vehicle"
    start = datetime.fromtimestamp(summary.start_ns / 1e9, tz=timezone.utc)
    return f"{vehicle}_{start:%Y%m%dT%H%M%SZ}_{sha256[:8]}"


@dataclass
class TopicStats:
    recording_id: str
    topic: str
    schema_name: str
    table: str | None
    sensor_id: str | None
    message_count: int
    total_bytes: int
    first_sensor_time_ns: int | None
    last_sensor_time_ns: int | None
    rate_hz: float | None
    median_period_ms: float | None
    max_gap_ms: float | None
    gap_count: int
    out_of_order_count: int
    latency_p50_ms: float | None
    latency_p99_ms: float | None
    decode_failures: int

    def to_row(self) -> dict:
        return dict(self.__dict__)


@dataclass
class _TopicAccumulator:
    topic: str
    schema_name: str
    table: str | None
    sensor_id: str | None = None
    total_bytes: int = 0
    decode_failures: int = 0
    sensor_times: array = field(default_factory=lambda: array("q"))
    latencies: array = field(default_factory=lambda: array("q"))

    def add(self, msg: LogMessage, sensor_time_ns: int, sensor_id: str | None) -> None:
        self.sensor_times.append(sensor_time_ns)
        self.latencies.append(msg.log_time_ns - sensor_time_ns)
        self.total_bytes += msg.size_bytes
        if self.sensor_id is None:
            self.sensor_id = sensor_id

    def finish(self, recording_id: str) -> TopicStats:
        times = np.frombuffer(self.sensor_times, dtype=np.int64)
        lat_ms = np.frombuffer(self.latencies, dtype=np.int64) / 1e6
        count = int(times.size)
        rate = median = max_gap = None
        gaps = out_of_order = 0
        if count >= 2:
            diffs = np.diff(times)
            out_of_order = int((diffs < 0).sum())
            periods = np.diff(np.sort(times)) / 1e6
            span_s = (times.max() - times.min()) / 1e9
            rate = (count - 1) / span_s if span_s > 0 else None
            median = float(np.median(periods))
            max_gap = float(periods.max())
            gaps = int((periods > GAP_FACTOR * median).sum()) if median > 0 else 0
        return TopicStats(
            recording_id=recording_id,
            topic=self.topic,
            schema_name=self.schema_name,
            table=self.table,
            sensor_id=self.sensor_id,
            message_count=count,
            total_bytes=self.total_bytes,
            first_sensor_time_ns=int(times.min()) if count else None,
            last_sensor_time_ns=int(times.max()) if count else None,
            rate_hz=rate,
            median_period_ms=median,
            max_gap_ms=max_gap,
            gap_count=gaps,
            out_of_order_count=out_of_order,
            latency_p50_ms=float(np.percentile(lat_ms, 50)) if count else None,
            latency_p99_ms=float(np.percentile(lat_ms, 99)) if count else None,
            decode_failures=self.decode_failures,
        )


class MetadataCollector:
    """Accumulates per-topic statistics while messages stream past."""

    def __init__(self, recording_id: str, summary: LogSummary, table_for_topic: dict):
        self.recording_id = recording_id
        self.summary = summary
        self._topics: dict[str, _TopicAccumulator] = {
            topic: _TopicAccumulator(topic, info.schema_name, table_for_topic.get(topic))
            for topic, info in summary.topics.items()
        }

    def observe(self, msg: LogMessage, sensor_time_ns: int, sensor_id: str | None) -> None:
        acc = self._topics.get(msg.topic)
        if acc is None:  # topic missing from the summary section
            acc = self._topics[msg.topic] = _TopicAccumulator(msg.topic, msg.schema_name, None)
        acc.add(msg, sensor_time_ns, sensor_id)

    def record_failure(self, topic: str) -> None:
        if topic in self._topics:
            self._topics[topic].decode_failures += 1

    def topic_stats(self) -> list[TopicStats]:
        return [acc.finish(self.recording_id) for acc in self._topics.values()]

    def recording_row(
        self,
        sha256: str,
        rows_per_table: dict[str, int],
        decode_failures: int,
        unmapped_topics: list[str],
    ) -> dict:
        s = self.summary
        info = s.metadata.get("recording_info", {})
        flat_metadata = {
            f"{record}.{key}": value
            for record, values in s.metadata.items()
            for key, value in values.items()
        }
        return {
            "recording_id": self.recording_id,
            "source_path": str(s.path.resolve()),
            "source_sha256": sha256,
            "source_size_bytes": s.size_bytes,
            "mcap_profile": s.profile,
            "vehicle_id": info.get("vehicle_id"),
            "location": info.get("location"),
            "start_time": s.start_ns // 1_000,
            "end_time": s.end_ns // 1_000,
            "duration_s": s.duration_s,
            "message_count": s.message_count,
            "topic_count": len(s.topics),
            "decode_failures": decode_failures,
            "unmapped_topics": sorted(unmapped_topics),
            "rows_per_table": sorted(rows_per_table.items()),
            "source_metadata": sorted(flat_metadata.items()),
            "ingested_at": int(datetime.now(timezone.utc).timestamp() * 1_000_000),
            "drivelake_version": __version__,
            "schema_version": SCHEMA_VERSION,
        }
