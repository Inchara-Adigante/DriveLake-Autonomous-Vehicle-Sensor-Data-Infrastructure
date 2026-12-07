"""The ingest pipeline: one MCAP drive log in, Parquet tables out.

Steps for each recording:

1. Read the MCAP summary (topics, types, time range) and hash the file.
2. Assign a deterministic recording ID.
3. Map each topic to an output table by its ROS 2 message type. Topics with
   unsupported types are listed as ``unmapped_topics`` and not decoded.
4. Stream every message once: decode it, turn it into rows, update the topic
   statistics and hand the rows to the Parquet sink.
5. Write the ``recordings`` and ``topic_stats`` metadata tables and commit all
   tables together. If anything fails, nothing is committed.
6. Write a JSON manifest describing the run to ``<out_dir>/_manifests/``.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from pathlib import Path

from drivelake.ingest.decoders import decoder_for, header_time_ns
from drivelake.ingest.metadata import MetadataCollector, file_sha256, make_recording_id
from drivelake.ingest.parquet_sink import ParquetSink
from drivelake.ingest.reader import DecodeFailure, McapLogReader
from drivelake.sensors import table_for_schema

MANIFEST_DIR = "_manifests"


@dataclass
class IngestResult:
    recording_id: str
    source_path: str
    source_size_bytes: int
    duration_s: float
    messages_decoded: int
    rows_per_table: dict[str, int]
    files: dict[str, str]
    decode_failures: list[dict] = field(default_factory=list)
    unmapped_topics: list[str] = field(default_factory=list)
    elapsed_s: float = 0.0

    @property
    def throughput_mb_s(self) -> float:
        return self.source_size_bytes / 1e6 / self.elapsed_s if self.elapsed_s else 0.0

    def to_dict(self) -> dict:
        return {**asdict(self), "throughput_mb_s": round(self.throughput_mb_s, 2)}


def ingest_recording(
    mcap_path: str | Path,
    out_dir: str | Path,
    recording_id: str | None = None,
    batch_rows: dict[str, int] | None = None,
) -> IngestResult:
    """Ingest one MCAP drive log into Parquet tables under ``out_dir``."""
    started = time.perf_counter()
    mcap_path, out_dir = Path(mcap_path), Path(out_dir)
    reader = McapLogReader(mcap_path)
    summary = reader.summary()
    sha256 = file_sha256(mcap_path)
    recording_id = recording_id or make_recording_id(summary, sha256)

    table_for_topic = {t: table_for_schema(i.schema_name) for t, i in summary.topics.items()}
    mapped = sorted(t for t, table in table_for_topic.items() if table)
    unmapped = sorted(t for t, table in table_for_topic.items() if not table)

    collector = MetadataCollector(recording_id, summary, table_for_topic)
    sink = ParquetSink(out_dir, recording_id, batch_rows=batch_rows)
    failures: list[DecodeFailure] = []
    rows_written: Counter[str] = Counter()
    decoded = 0

    def on_decode_error(failure: DecodeFailure) -> None:
        failures.append(failure)
        collector.record_failure(failure.topic)

    try:
        for msg in reader.iter_messages(topics=mapped, on_error=on_decode_error):
            table = table_for_topic[msg.topic]
            try:
                rows = decoder_for(table)(msg, recording_id)
            except Exception as exc:  # message decoded but its contents are unusable
                on_decode_error(
                    DecodeFailure(
                        msg.topic, msg.schema_name, msg.log_time_ns, f"{type(exc).__name__}: {exc}"
                    )
                )
                continue
            decoded += 1
            header = msg.message.header
            collector.observe(msg, header_time_ns(msg.message) or msg.log_time_ns, header.frame_id)
            sink.add(table, rows)
            rows_written[table] += len(rows)

        sink.add("topic_stats", [s.to_row() for s in collector.topic_stats()])
        sink.add(
            "recordings",
            [collector.recording_row(sha256, dict(rows_written), len(failures), unmapped)],
        )
        committed = sink.commit()
    except BaseException:
        sink.abort()
        raise

    result = IngestResult(
        recording_id=recording_id,
        source_path=str(mcap_path),
        source_size_bytes=summary.size_bytes,
        duration_s=summary.duration_s,
        messages_decoded=decoded,
        rows_per_table=dict(rows_written),
        files={table: str(out.path) for table, out in committed.tables.items()},
        decode_failures=[asdict(f) for f in failures],
        unmapped_topics=unmapped,
        elapsed_s=time.perf_counter() - started,
    )
    _write_manifest(out_dir, result)
    return result


def _write_manifest(out_dir: Path, result: IngestResult) -> Path:
    path = out_dir / MANIFEST_DIR / f"{result.recording_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result.to_dict(), indent=2) + "\n")
    return path
