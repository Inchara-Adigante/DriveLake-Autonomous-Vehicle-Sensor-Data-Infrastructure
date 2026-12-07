"""Streaming reader for ROS 2 MCAP drive logs.

Wraps the ``mcap`` library with two things DriveLake needs:

* A cheap :meth:`McapLogReader.summary` that answers "what is in this file?"
  (topics, message types, counts, time range, metadata) from the MCAP summary
  section, without reading any message data.
* :meth:`McapLogReader.iter_messages`, which decodes messages one at a time.
  A message that fails to decode is recorded in ``decode_failures`` and
  skipped, so one corrupt message does not abort a multi-gigabyte recording.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from mcap.reader import make_reader
from mcap_ros2.decoder import DecoderFactory


@dataclass(frozen=True)
class LogMessage:
    """One decoded message from a drive log."""

    topic: str
    schema_name: str
    log_time_ns: int
    publish_time_ns: int
    sequence: int
    size_bytes: int
    message: Any


@dataclass(frozen=True)
class DecodeFailure:
    """A message that could not be decoded."""

    topic: str
    schema_name: str
    log_time_ns: int
    error: str


@dataclass(frozen=True)
class TopicInfo:
    topic: str
    schema_name: str
    message_encoding: str
    message_count: int


@dataclass
class LogSummary:
    """Contents of a drive log, read from its MCAP summary section."""

    path: Path
    size_bytes: int
    profile: str
    start_ns: int
    end_ns: int
    message_count: int
    topics: dict[str, TopicInfo] = field(default_factory=dict)
    metadata: dict[str, dict[str, str]] = field(default_factory=dict)

    @property
    def duration_s(self) -> float:
        return max(0, self.end_ns - self.start_ns) / 1e9


class McapLogReader:
    """Read and decode a ROS 2 MCAP drive log."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        if not self.path.is_file():
            raise FileNotFoundError(self.path)
        self.decode_failures: list[DecodeFailure] = []
        self.skipped_unsupported: int = 0

    def summary(self) -> LogSummary:
        """Describe the file without decoding message data."""
        with open(self.path, "rb") as f:
            reader = make_reader(f)
            header = reader.get_header()
            summary = reader.get_summary()
            metadata = {m.name: dict(m.metadata) for m in reader.iter_metadata()}
            if summary is None or summary.statistics is None:
                return self._summary_by_scan(header.profile, metadata)

            stats = summary.statistics
            topics = {}
            for channel_id, channel in summary.channels.items():
                schema = summary.schemas.get(channel.schema_id)
                topics[channel.topic] = TopicInfo(
                    topic=channel.topic,
                    schema_name=schema.name if schema else "",
                    message_encoding=channel.message_encoding,
                    message_count=stats.channel_message_counts.get(channel_id, 0),
                )
            return LogSummary(
                path=self.path,
                size_bytes=self.path.stat().st_size,
                profile=header.profile,
                start_ns=stats.message_start_time,
                end_ns=stats.message_end_time,
                message_count=stats.message_count,
                topics=topics,
                metadata=metadata,
            )

    def _summary_by_scan(self, profile: str, metadata: dict) -> LogSummary:
        """Fallback for files written without a summary section: scan every record."""
        counts: dict[str, int] = {}
        info: dict[str, tuple[str, str]] = {}
        start, end, total = None, None, 0
        with open(self.path, "rb") as f:
            for schema, channel, msg in make_reader(f).iter_messages(log_time_order=False):
                counts[channel.topic] = counts.get(channel.topic, 0) + 1
                info[channel.topic] = (schema.name if schema else "", channel.message_encoding)
                start = msg.log_time if start is None else min(start, msg.log_time)
                end = msg.log_time if end is None else max(end, msg.log_time)
                total += 1
        topics = {
            topic: TopicInfo(topic, info[topic][0], info[topic][1], count)
            for topic, count in counts.items()
        }
        return LogSummary(
            path=self.path,
            size_bytes=self.path.stat().st_size,
            profile=profile,
            start_ns=start or 0,
            end_ns=end or 0,
            message_count=total,
            topics=topics,
            metadata=metadata,
        )

    def iter_messages(
        self,
        topics: Iterable[str] | None = None,
        on_error: Callable[[DecodeFailure], None] | None = None,
    ) -> Iterator[LogMessage]:
        """Yield decoded messages in log-time order.

        Messages that are not CDR-encoded ROS 2 messages are counted in
        ``skipped_unsupported``. Messages that fail to decode are recorded in
        ``decode_failures`` (and passed to ``on_error`` if given) and skipped.
        """
        factory = DecoderFactory()
        decoders: dict[int, Callable[[bytes], Any] | None] = {}
        with open(self.path, "rb") as f:
            reader = make_reader(f)
            for schema, channel, msg in reader.iter_messages(
                topics=list(topics) if topics is not None else None, log_time_order=True
            ):
                schema_name = schema.name if schema else ""
                if channel.id not in decoders:
                    try:
                        decoders[channel.id] = factory.decoder_for(channel.message_encoding, schema)
                    except Exception:  # a broken schema makes the whole channel unreadable
                        decoders[channel.id] = None
                decode = decoders[channel.id]
                if decode is None:
                    self.skipped_unsupported += 1
                    continue
                try:
                    decoded = decode(msg.data)
                except Exception as exc:
                    failure = DecodeFailure(
                        channel.topic, schema_name, msg.log_time, f"{type(exc).__name__}: {exc}"
                    )
                    self.decode_failures.append(failure)
                    if on_error is not None:
                        on_error(failure)
                    continue
                yield LogMessage(
                    topic=channel.topic,
                    schema_name=schema_name,
                    log_time_ns=msg.log_time,
                    publish_time_ns=msg.publish_time,
                    sequence=msg.sequence,
                    size_bytes=len(msg.data),
                    message=decoded,
                )
