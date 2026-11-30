"""Command-line entry point for the Macro Lab project."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from typing import Iterable

from macro_lab.config import HTTP
from macro_lab.verify import run_checks, summarize


def _cmd_verify_sources(args: argparse.Namespace) -> int:
    from macro_lab.http import build_session

    session = build_session()
    results = run_checks(session, timeout=args.timeout, include_bulk=not args.skip_bulk)
    if args.json:
        payload = [
            {"name": r.name, "status": r.status, "detail": r.detail} for r in results
        ]
        print(json.dumps(payload, indent=2))
    else:
        width = max(len(result.name) for result in results)
        for result in results:
            marker = {"ok": "ok  ", "warn": "warn", "fail": "FAIL"}[result.status]
            print(f"[{marker}] {result.name.ljust(width)}  {result.detail}")
    ok, warn, fail = summarize(results)
    print(f"\n{ok} ok, {warn} warning(s), {fail} failure(s)")
    return 1 if fail else 0


def _ingester_modules():
    from macro_lab.ingest import bcb_focus, bcb_sgs, comex_stat, ibge_sidra

    return {
        "sgs": bcb_sgs,
        "focus": bcb_focus,
        "sidra": ibge_sidra,
        "comex": comex_stat,
    }


def _selected_modules(source: str) -> Iterable:
    modules = _ingester_modules()
    if source == "all":
        return modules.values()
    return [modules[source]]


def _cmd_ingest(args: argparse.Namespace) -> int:
    from macro_lab.bronze import IngestStats, write_batches
    from macro_lab.http import build_session

    session = build_session()
    since = date.fromisoformat(args.since)
    until = date.fromisoformat(args.until) if args.until else None
    spark = None
    totals = IngestStats()
    try:
        for module in _selected_modules(args.source):
            source_stats = IngestStats()
            for batch in module.collect(session, since, until=until):
                source_stats.batches += 1
                print(
                    f"{module.SOURCE}: {batch.table} "
                    f"{len(batch.records)} row(s) from {len(batch.payload)} bytes"
                )
                if args.dry_run:
                    continue
                if spark is None:
                    from macro_lab.spark import get_spark

                    spark = get_spark("macro-lab-ingest", master="local[1]")
                batch_stats = write_batches(spark, [batch])
                source_stats.written_rows += batch_stats.written_rows
                source_stats.skipped_batches += batch_stats.skipped_batches
                source_stats.raw_files.extend(batch_stats.raw_files)
            totals.batches += source_stats.batches
            totals.written_rows += source_stats.written_rows
            totals.skipped_batches += source_stats.skipped_batches
            totals.raw_files.extend(source_stats.raw_files)
            print(
                f"{module.SOURCE}: batches={source_stats.batches} "
                f"written={source_stats.written_rows} "
                f"skipped={source_stats.skipped_batches}"
            )
    finally:
        if spark is not None:
            spark.stop()

    if args.dry_run:
        print(f"\ndry run: {totals.batches} batch(es), nothing written")
        return 0
    print(
        f"\nbatches={totals.batches} written_rows={totals.written_rows} "
        f"skipped_batches={totals.skipped_batches} raw_files={len(totals.raw_files)}"
    )
    return 0


def _cmd_silver(args: argparse.Namespace) -> int:
    from macro_lab.silver import build_silver
    from macro_lab.spark import get_spark

    spark = get_spark("macro-lab-silver", master="local[2]")
    try:
        stats = build_silver(spark, args.tables)
    finally:
        spark.stop()
    for name, (before, after) in stats.items():
        print(f"silver.{name}: bronze={before} silver={after} dropped={before - after}")
    print(f"\nbuilt {len(stats)} Silver table(s)")
    return 0


def _cmd_gold(args: argparse.Namespace) -> int:
    from macro_lab.gold import build_gold
    from macro_lab.spark import get_spark

    spark = get_spark("macro-lab-gold", master="local[2]")
    try:
        stats = build_gold(spark, args.tables)
    finally:
        spark.stop()
    for name, rows in stats.items():
        print(f"gold.{name}: rows={rows}")
    print(f"\nbuilt {len(stats)} Gold table(s)")
    return 0


def _cmd_marts(args: argparse.Namespace) -> int:
    from macro_lab.marts import build_marts

    counts = build_marts()
    for name, rows in counts.items():
        print(f"mart.{name}: rows={rows}")
    print(f"\nbuilt {len(counts)} DuckDB mart(s)")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="macro-lab")
    parser.add_argument("--timeout", type=int, default=HTTP.timeout_seconds)
    sub = parser.add_subparsers(dest="command", required=True)

    verify = sub.add_parser("verify-sources", help="hit live sources and validate payloads")
    verify.add_argument("--json", action="store_true", help="emit JSON instead of a table")
    verify.add_argument(
        "--skip-bulk", action="store_true", help="skip the Comex bulk-CSV host probe"
    )
    verify.set_defaults(func=_cmd_verify_sources)

    ingest = sub.add_parser("ingest", help="ingest sources into the Bronze layer")
    ingest.add_argument("source", choices=["all", "sgs", "focus", "sidra", "comex"])
    ingest.add_argument("--since", default="2003-01-01", help="start date (YYYY-MM-DD)")
    ingest.add_argument("--until", default=None, help="end date (YYYY-MM-DD), default today")
    ingest.add_argument(
        "--dry-run", action="store_true", help="fetch and parse without writing"
    )
    ingest.set_defaults(func=_cmd_ingest)

    silver = sub.add_parser("silver", help="rebuild Silver from Bronze")
    silver.add_argument(
        "tables",
        nargs="*",
        default=["all"],
        choices=["all", "sgs", "focus", "sidra", "comex"],
        help="tables to rebuild (default: all)",
    )
    silver.set_defaults(func=_cmd_silver)

    gold = sub.add_parser("gold", help="rebuild Gold Parquet from Silver")
    gold.add_argument(
        "tables",
        nargs="*",
        default=["all"],
        choices=["all", "macro_monthly", "macro_quarterly", "focus_weekly", "comex_snapshot"],
        help="tables to rebuild (default: all)",
    )
    gold.set_defaults(func=_cmd_gold)

    marts = sub.add_parser("marts", help="build DuckDB marts from Gold Parquet")
    marts.set_defaults(func=_cmd_marts)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
