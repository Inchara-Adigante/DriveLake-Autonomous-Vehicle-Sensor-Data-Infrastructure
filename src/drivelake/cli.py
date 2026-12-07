"""``drivelake`` command-line tool.

Commands::

    drivelake generate-sample --out data/raw/sample.mcap
    drivelake inspect data/raw/sample.mcap
    drivelake ingest data/raw/ --out data/parquet
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from drivelake import __version__


def _find_logs(inputs: Sequence[str]) -> list[Path]:
    paths: list[Path] = []
    for item in inputs:
        p = Path(item)
        paths.extend(sorted(p.rglob("*.mcap")) if p.is_dir() else [p])
    return paths


def _cmd_generate(args: argparse.Namespace) -> int:
    from drivelake.synth import GenerationConfig, generate_drive_log

    cfg = GenerationConfig(
        duration_s=args.duration,
        seed=args.seed,
        vehicle_id=args.vehicle_id,
        lidar_points=args.lidar_points,
    )
    summary = generate_drive_log(args.out, cfg)
    size_mb = summary.path.stat().st_size / 1e6
    print(f"Wrote {summary.path} ({size_mb:.1f} MB, {summary.total_messages} messages)")
    for topic, count in sorted(summary.messages_per_topic.items()):
        dropped = summary.dropped_per_topic.get(topic, 0)
        print(f"  {topic:<36} {count:>6} messages  ({dropped} dropped)")
    return 0


def _cmd_inspect(args: argparse.Namespace) -> int:
    from drivelake.ingest.reader import McapLogReader
    from drivelake.sensors import table_for_schema

    summary = McapLogReader(args.path).summary()
    if args.json:
        data = {
            "path": str(summary.path),
            "size_bytes": summary.size_bytes,
            "profile": summary.profile,
            "start_ns": summary.start_ns,
            "end_ns": summary.end_ns,
            "duration_s": summary.duration_s,
            "message_count": summary.message_count,
            "metadata": summary.metadata,
            "topics": {
                t: {**vars(i), "table": table_for_schema(i.schema_name)}
                for t, i in summary.topics.items()
            },
        }
        print(json.dumps(data, indent=2))
        return 0

    print(
        f"File:      {summary.path} ({summary.size_bytes / 1e6:.1f} MB, profile={summary.profile})"
    )
    print(f"Duration:  {summary.duration_s:.2f} s")
    print(f"Messages:  {summary.message_count}")
    for name, values in summary.metadata.items():
        print(f"Metadata:  {name}: " + ", ".join(f"{k}={v}" for k, v in values.items()))
    print()
    print(f"{'TOPIC':<36} {'TYPE':<34} {'COUNT':>7} {'HZ':>7}  TABLE")
    for topic, info in sorted(summary.topics.items()):
        hz = info.message_count / summary.duration_s if summary.duration_s else 0
        table = table_for_schema(info.schema_name) or "(unsupported)"
        print(f"{topic:<36} {info.schema_name:<34} {info.message_count:>7} {hz:>7.1f}  {table}")
    return 0


def _cmd_ingest(args: argparse.Namespace) -> int:
    from drivelake.ingest.pipeline import ingest_recording

    logs = _find_logs(args.inputs)
    if not logs:
        print("No .mcap files found.", file=sys.stderr)
        return 1
    failed = 0
    results = []
    for path in logs:
        try:
            result = ingest_recording(path, args.out)
        except Exception as exc:
            failed += 1
            print(f"FAILED  {path}: {type(exc).__name__}: {exc}", file=sys.stderr)
            continue
        results.append(result.to_dict())
        if not args.json:
            rows = ", ".join(f"{t}={n}" for t, n in sorted(result.rows_per_table.items()))
            print(
                f"OK      {path} -> {result.recording_id}\n"
                f"        {result.messages_decoded} messages in {result.elapsed_s:.2f} s "
                f"({result.throughput_mb_s:.1f} MB/s), rows: {rows}"
            )
            if result.decode_failures:
                print(f"        {len(result.decode_failures)} messages failed to decode")
            if result.unmapped_topics:
                print(f"        skipped unsupported topics: {', '.join(result.unmapped_topics)}")
    if args.json:
        print(json.dumps(results, indent=2))
    print(f"\n{len(results)} ingested, {failed} failed. Output: {args.out}", file=sys.stderr)
    return 1 if failed else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="drivelake", description="Autonomous vehicle sensor data infrastructure."
    )
    parser.add_argument("--version", action="version", version=f"drivelake {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate-sample", help="write a synthetic ROS 2 MCAP drive log")
    gen.add_argument("--out", default="data/raw/sample.mcap", help="output .mcap path")
    gen.add_argument("--duration", type=float, default=20.0, help="seconds of driving")
    gen.add_argument("--seed", type=int, default=7)
    gen.add_argument("--vehicle-id", default="dl-test-01")
    gen.add_argument("--lidar-points", type=int, default=4096, help="points per lidar sweep")
    gen.set_defaults(func=_cmd_generate)

    insp = sub.add_parser("inspect", help="show what is in a drive log without decoding it")
    insp.add_argument("path")
    insp.add_argument("--json", action="store_true", help="print JSON instead of a table")
    insp.set_defaults(func=_cmd_inspect)

    ing = sub.add_parser("ingest", help="convert MCAP drive logs to Parquet tables")
    ing.add_argument("inputs", nargs="+", help=".mcap files or folders containing them")
    ing.add_argument("--out", default="data/parquet", help="output folder")
    ing.add_argument("--json", action="store_true", help="print results as JSON")
    ing.set_defaults(func=_cmd_ingest)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
