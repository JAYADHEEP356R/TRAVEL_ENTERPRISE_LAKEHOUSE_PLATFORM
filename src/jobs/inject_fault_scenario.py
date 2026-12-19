"""Inject pre-staged synthetic Day-16+ fault files from fault_scenarios/ into live Auto Loader paths.

Supports copying partner_settlements first and booking_events second so the Databricks
File Arrival trigger on booking_events/ fires once all fault batches have landed.
"""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from pyspark.sql import SparkSession


def _copy_and_retarget_date(src_file: Path, dst_file: Path, source_date: str, target_date: str) -> int:
    """Copy a JSONL or CSV file into dst_file, optionally retargeting batch_date timestamps."""
    dst_file.parent.mkdir(parents=True, exist_ok=True)
    if source_date == target_date:
        shutil.copy2(src_file, dst_file)
        with src_file.open("r", encoding="utf-8") as fh:
            return sum(1 for _ in fh)

    text = src_file.read_text(encoding="utf-8")
    # Update date string and compact YYYYMMDD ID prefixes consistently
    src_compact = source_date.replace("-", "")
    dst_compact = target_date.replace("-", "")
    updated = text.replace(source_date, target_date).replace(src_compact, dst_compact)
    dst_file.write_text(updated, encoding="utf-8")
    lines = [ln for ln in updated.splitlines() if ln.strip()]
    return max(0, len(lines) - (1 if src_file.suffix == ".csv" else 0))


def inject_pair(
    volume_root: Path,
    booking_scenario: str,
    settlement_scenario: str,
    source_date: str,
    target_date: str,
) -> dict[str, int]:
    """Copy settlement batch first, then booking batch, to avoid race conditions on file arrival trigger."""
    s_src = volume_root / "fault_scenarios" / settlement_scenario / "partner_settlements" / f"batch_date={source_date}" / f"partner_settlements_{source_date}.csv"
    s_dst = volume_root / "partner_settlements" / f"batch_date={target_date}" / f"partner_settlements_{target_date}.csv"
    if not s_src.exists():
        raise FileNotFoundError(f"Missing staged fault file: {s_src}")
    s_rows = _copy_and_retarget_date(s_src, s_dst, source_date, target_date)

    b_src = volume_root / "fault_scenarios" / booking_scenario / "booking_events" / f"batch_date={source_date}" / f"booking_events_{source_date}.jsonl"
    b_dst = volume_root / "booking_events" / f"batch_date={target_date}" / f"booking_events_{target_date}.jsonl"
    if not b_src.exists():
        raise FileNotFoundError(f"Missing staged fault file: {b_src}")
    b_rows = _copy_and_retarget_date(b_src, b_dst, source_date, target_date)

    return {"partner_settlements": s_rows, "booking_events": b_rows}


def main() -> None:
    parser = argparse.ArgumentParser(description="Inject controlled synthetic fault batches into DE-057 raw_landing.")
    parser.add_argument("--catalog", default="jayadheep_r", help="Target Unity Catalog")
    parser.add_argument(
        "--mode",
        default="all_4_demo",
        choices=["all_4_demo", "single"],
        help="all_4_demo injects Day-16 (volume_null_spike + dist_and_duplicates) & Day-17 (schema_drift + freshness_breach)",
    )
    parser.add_argument("--booking-scenario", default="volume_null_spike")
    parser.add_argument("--settlement-scenario", default="dist_and_duplicates")
    parser.add_argument("--source-date", default="2026-12-19")
    parser.add_argument("--target-date", default="2026-12-19")
    args = parser.parse_args()

    # Keep Spark session initialized cleanly on Databricks Serverless
    SparkSession.builder.getOrCreate()
    volume_root = Path(f"/Volumes/{args.catalog}/bronze/raw_landing")

    if args.mode == "all_4_demo":
        day16 = inject_pair(
            volume_root=volume_root,
            booking_scenario="volume_null_spike",
            settlement_scenario="dist_and_duplicates",
            source_date="2026-12-19",
            target_date="2026-12-19",
        )
        day17 = inject_pair(
            volume_root=volume_root,
            booking_scenario="schema_drift",
            settlement_scenario="freshness_breach",
            source_date="2026-12-19",
            target_date="2026-12-20",
        )
        print(json.dumps({"mode": "all_4_demo", "2026-12-19": day16, "2026-12-20": day17}))
    else:
        res = inject_pair(
            volume_root=volume_root,
            booking_scenario=args.booking_scenario,
            settlement_scenario=args.settlement_scenario,
            source_date=args.source_date,
            target_date=args.target_date,
        )
        print(json.dumps({"mode": "single", args.target_date: res}))


if __name__ == "__main__":
    main()
