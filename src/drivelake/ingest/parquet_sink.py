"""Batched Parquet writer with all-or-nothing commits per recording.

Output layout (Hive-style, so DuckDB, Spark and PyArrow datasets read the
``recording_id`` partition column automatically)::

    <out_dir>/<table>/recording_id=<id>/part-00000.parquet

Rows are buffered per table and flushed as one Parquet row group per batch,
so memory stays bounded no matter how long the recording is.

Files are first written under ``<out_dir>/_staging/<id>/``. Only
:meth:`ParquetSink.commit` moves them into place, replacing any earlier
output for the same recording. A crash mid-ingest therefore never leaves a
half-written recording in the dataset, and re-ingesting a recording is
idempotent.
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from drivelake.ingest.decoders import Row
from drivelake.schemas import schema_for

# Rows per row group. Camera and lidar rows are large (images, point clouds),
# so they flush far more often than the small scalar tables.
DEFAULT_BATCH_ROWS = {
    "camera": 64,
    "lidar": 32,
    "radar": 50_000,
    "imu": 50_000,
    "telemetry": 50_000,
}
STAGING_DIR = "_staging"


@dataclass
class TableOutput:
    table: str
    path: Path
    rows: int = 0
    row_groups: int = 0
    size_bytes: int = 0


@dataclass
class SinkResult:
    recording_id: str
    tables: dict[str, TableOutput] = field(default_factory=dict)

    @property
    def total_rows(self) -> int:
        return sum(t.rows for t in self.tables.values())


def column_encodings(schema: pa.Schema) -> tuple[list[str], list[str]]:
    """Choose Parquet encodings per column.

    Returns ``(dictionary_columns, byte_stream_split_columns)`` as leaf column
    paths. Dictionary encoding suits repetitive values (IDs, topics, gear),
    but on high-entropy floats such as lidar coordinates it only adds a
    dictionary that overflows and wastes space. Those columns use
    ``BYTE_STREAM_SPLIT`` instead, which groups the bytes of each float so
    zstd compresses them well. Encoded images are already compressed and get
    neither.
    """
    dictionary, split = [], []
    for f in schema:
        is_list = pa.types.is_list(f.type)
        value_type = f.type.value_type if is_list else f.type
        path = f"{f.name}.list.element" if is_list else f.name
        if pa.types.is_floating(value_type):
            split.append(path)
        elif not pa.types.is_binary(value_type):
            dictionary.append(path)
    return dictionary, split


def rows_to_table(rows: list[Row], schema: pa.Schema) -> pa.Table:
    """Convert decoder rows to an Arrow table, column by column.

    List columns holding numpy arrays (lidar points) are built from one
    concatenated buffer plus offsets instead of element by element.
    """
    arrays = []
    for f in schema:
        values = [row.get(f.name) for row in rows]
        if pa.types.is_list(f.type) and any(isinstance(v, np.ndarray) for v in values):
            arrays.append(_list_array(values, f.type))
        else:
            arrays.append(pa.array(values, type=f.type))
    return pa.Table.from_arrays(arrays, schema=schema)


def _list_array(values: list, list_type: pa.ListType) -> pa.Array:
    lengths = [0 if v is None else len(v) for v in values]
    offsets = np.zeros(len(values) + 1, dtype=np.int32)
    np.cumsum(lengths, out=offsets[1:])
    present = [np.asarray(v) for v in values if v is not None]
    flat = np.concatenate(present) if present else np.array([])
    nulls = [v is None for v in values]
    mask = pa.array(nulls) if any(nulls) else None
    return pa.ListArray.from_arrays(
        pa.array(offsets), pa.array(flat, type=list_type.value_type), mask=mask
    )


class ParquetSink:
    """Collects rows for one recording and writes one Parquet file per table."""

    def __init__(
        self,
        out_dir: str | Path,
        recording_id: str,
        batch_rows: dict[str, int] | None = None,
        compression: str = "zstd",
    ):
        self.out_dir = Path(out_dir)
        self.recording_id = recording_id
        self.batch_rows = {**DEFAULT_BATCH_ROWS, **(batch_rows or {})}
        self.compression = compression
        self.staging = self.out_dir / STAGING_DIR / recording_id
        shutil.rmtree(self.staging, ignore_errors=True)
        self._buffers: dict[str, list[Row]] = {}
        self._writers: dict[str, pq.ParquetWriter] = {}
        self._outputs: dict[str, TableOutput] = {}
        self._closed = False

    def _partition(self, root: Path, table: str) -> Path:
        return root / table / f"recording_id={self.recording_id}"

    def add(self, table: str, rows: list[Row]) -> None:
        if self._closed:
            raise RuntimeError("sink is already committed or aborted")
        if not rows:
            return
        buffer = self._buffers.setdefault(table, [])
        buffer.extend(rows)
        if len(buffer) >= self.batch_rows.get(table, 10_000):
            self._flush(table)

    def _flush(self, table: str) -> None:
        rows = self._buffers.get(table)
        if not rows:
            return
        schema = schema_for(table)
        writer = self._writers.get(table)
        if writer is None:
            path = self._partition(self.staging, table) / "part-00000.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            dictionary, split = column_encodings(schema)
            writer = pq.ParquetWriter(
                path,
                schema,
                compression=self.compression,
                write_statistics=True,
                use_dictionary=dictionary,
                use_byte_stream_split=split,
            )
            self._writers[table] = writer
            self._outputs[table] = TableOutput(table=table, path=path)
        arrow_table = rows_to_table(rows, schema)
        writer.write_table(arrow_table, row_group_size=len(rows))
        out = self._outputs[table]
        out.rows += len(rows)
        out.row_groups += 1
        self._buffers[table] = []

    def commit(self) -> SinkResult:
        """Flush everything and atomically replace this recording's output."""
        for table in list(self._buffers):
            self._flush(table)
        for writer in self._writers.values():
            writer.close()
        result = SinkResult(recording_id=self.recording_id)
        for table, out in self._outputs.items():
            final_dir = self._partition(self.out_dir, table)
            shutil.rmtree(final_dir, ignore_errors=True)
            final_dir.parent.mkdir(parents=True, exist_ok=True)
            out.path.parent.rename(final_dir)
            out.path = final_dir / out.path.name
            out.size_bytes = out.path.stat().st_size
            result.tables[table] = out
        self._cleanup()
        return result

    def abort(self) -> None:
        """Discard everything written so far for this recording."""
        for writer in self._writers.values():
            writer.close()
        self._cleanup()

    def _cleanup(self) -> None:
        self._closed = True
        shutil.rmtree(self.staging, ignore_errors=True)
        staging_root = self.out_dir / STAGING_DIR
        if staging_root.is_dir() and not any(staging_root.iterdir()):
            staging_root.rmdir()
