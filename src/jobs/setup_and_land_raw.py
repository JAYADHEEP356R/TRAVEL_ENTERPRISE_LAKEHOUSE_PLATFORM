"""Databricks serverless job task: create jayadheep_r schemas/volume and land raw synthetic data."""

from __future__ import annotations

import argparse
import inspect
import sys
from datetime import date
from pathlib import Path


def _resolve_src_root() -> Path:
    if "__file__" in globals():
        return Path(__file__).resolve().parents[1]
    frame = inspect.currentframe()
    if frame is not None:
        co_file = frame.f_code.co_filename
        if co_file and not co_file.startswith("<"):
            return Path(co_file).resolve().parents[1]
    cwd = Path.cwd()
    return cwd / "src" if (cwd / "src").exists() else cwd


SRC_ROOT = _resolve_src_root()
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from pyspark.sql import SparkSession

from data_gen.travel_raw_generator import generate_all_datasets


def ensure_uc_structure(spark: SparkSession, catalog: str) -> None:
    """Idempotently create medallion schemas and raw_landing Volume in Unity Catalog."""
    for schema in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`bronze`.`raw_landing`")


def main() -> None:
    parser = argparse.ArgumentParser(description="Setup UC schemas/volume and land raw Travel datasets.")
    parser.add_argument("--catalog", default="jayadheep_r", help="Target Unity Catalog name")
    parser.add_argument("--start-date", default="2026-12-04", help="Baseline start date (YYYY-MM-DD)")
    parser.add_argument("--baseline-days", type=int, default=15, help="Baseline + happy-path days")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    ensure_uc_structure(spark, args.catalog)

    volume_root = Path(f"/Volumes/{args.catalog}/bronze/raw_landing")
    summary = generate_all_datasets(
        output_root=volume_root,
        start_date=date.fromisoformat(args.start_date),
        baseline_days=args.baseline_days,
    )
    print(
        f"[OK] Raw landing complete at {summary.base_path}: "
        f"{summary.baseline_days} baseline days "
        f"({summary.total_booking_events} booking_events, "
        f"{summary.total_partner_settlements} partner_settlements) + "
        f"{len(summary.fault_scenarios)} fault scenarios: {summary.fault_scenarios}"
    )


if __name__ == "__main__":
    main()
