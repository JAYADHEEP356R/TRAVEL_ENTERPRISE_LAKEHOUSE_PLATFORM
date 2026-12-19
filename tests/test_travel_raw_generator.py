"""Unit tests for synthetic Travel data generator and fault scenarios."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pandas as pd

from data_gen.travel_raw_generator import FAULT_SCENARIOS, generate_all_datasets


def test_generate_all_datasets_baseline_and_faults(tmp_path: Path) -> None:
    summary = generate_all_datasets(
        output_root=tmp_path,
        start_date=date(2026, 12, 4),
        baseline_days=15,
    )

    assert summary.baseline_days == 15
    assert summary.total_booking_events > 4500
    assert summary.total_partner_settlements > 3000
    assert set(summary.fault_scenarios.keys()) == set(FAULT_SCENARIOS)

    # Reference files exist and are populated
    sla_df = pd.read_csv(tmp_path / "reference" / "partner_sla_master.csv")
    partners_df = pd.read_csv(tmp_path / "reference" / "dim_partners.csv")
    assert set(sla_df["feed_name"]) == {"booking_events", "partner_settlements"}
    assert len(partners_df) == 8

    # Happy path day 15 exists in both formats
    happy_bookings_path = tmp_path / "booking_events" / "batch_date=2026-12-18" / "booking_events_2026-12-18.jsonl"
    happy_stl_path = tmp_path / "partner_settlements" / "batch_date=2026-12-18" / "partner_settlements_2026-12-18.csv"
    assert happy_bookings_path.exists()
    assert happy_stl_path.exists()

    # Check volume_null_spike fault signature
    vol_fault_path = (
        tmp_path
        / "fault_scenarios"
        / "volume_null_spike"
        / "booking_events"
        / "batch_date=2026-12-19"
        / "booking_events_2026-12-19.jsonl"
    )
    vol_rows = [json.loads(line) for line in vol_fault_path.read_text(encoding="utf-8").splitlines()]
    assert len(vol_rows) > 800
    assert sum(1 for r in vol_rows if r["customer_id"] is None) > 100

    # Check schema_drift fault signature
    drift_path = (
        tmp_path
        / "fault_scenarios"
        / "schema_drift"
        / "booking_events"
        / "batch_date=2026-12-19"
        / "booking_events_2026-12-19.jsonl"
    )
    drift_rows = [json.loads(line) for line in drift_path.read_text(encoding="utf-8").splitlines()]
    assert any("loyalty_tier_v2" in r and "total_fare_amt" in r for r in drift_rows)

    # Check dist_and_duplicates fault signature
    dup_stl_path = (
        tmp_path
        / "fault_scenarios"
        / "dist_and_duplicates"
        / "partner_settlements"
        / "batch_date=2026-12-19"
        / "partner_settlements_2026-12-19.csv"
    )
    dup_df = pd.read_csv(dup_stl_path)
    assert dup_df["settlement_id"].duplicated().sum() >= 5
    assert (dup_df["net_payable_usd"] < 0).sum() >= 1

    # Check freshness_breach fault signature (>60 min past 10:00Z anchor)
    fresh_path = (
        tmp_path
        / "fault_scenarios"
        / "freshness_breach"
        / "partner_settlements"
        / "batch_date=2026-12-19"
        / "partner_settlements_2026-12-19.csv"
    )
    fresh_df = pd.read_csv(fresh_path)
    batch_ts = datetime.fromisoformat(fresh_df["batch_ts"].iloc[0].replace("Z", "+00:00"))
    anchor = datetime(2026, 12, 19, 10, 0, 0, tzinfo=batch_ts.tzinfo)
    assert (batch_ts - anchor).total_seconds() / 60.0 > 120
