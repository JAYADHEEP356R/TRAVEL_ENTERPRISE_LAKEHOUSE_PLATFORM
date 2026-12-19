"""Deterministic synthetic Travel data generator and fault injector for DE-057.

Generates:
1. Reference metadata:
   - partner_sla_master.csv (metadata-driven DQ thresholds, SLAs, and routing owners)
   - dim_partners.csv (travel partners across airlines, hotels, car rentals, cruises)
2. Feed 1: booking_events (*.jsonl) — operational travel booking event stream
3. Feed 2: partner_settlements (*.csv) — partner financial settlement batch files
4. Controlled Day-16 fault scenarios:
   - volume_null_spike
   - dist_and_duplicates
   - schema_drift
   - freshness_breach

Can write directly to a local directory (data/sample/) or to a Databricks Unity
Catalog Volume (/Volumes/<catalog>/bronze/raw_landing/) from a Databricks Job.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from faker import Faker

SEED = 42

PARTNERS = [
    ("AIR-INDIGO", "IndiGo Airlines", "AIRLINE", "TIER_1", "PARTNER_SFTP_APAC", 0.06, 0.28),
    ("AIR-EMIRATES", "Emirates Airlines", "AIRLINE", "TIER_1", "PARTNER_SFTP_EMEA", 0.07, 0.20),
    ("AIR-LUFTHANSA", "Lufthansa Group", "AIRLINE", "TIER_1", "PARTNER_SFTP_EU", 0.065, 0.12),
    ("HTL-MARRIOTT", "Marriott International", "HOTEL", "TIER_1", "PARTNER_SFTP_NA", 0.12, 0.16),
    ("HTL-TAJ", "Taj Hotels", "HOTEL", "TIER_2", "PARTNER_SFTP_APAC", 0.11, 0.09),
    ("HTL-ACCOR", "Accor Hospitality", "HOTEL", "TIER_2", "PARTNER_SFTP_EU", 0.10, 0.06),
    ("CAR-HERTZ", "Hertz Mobility", "CAR", "TIER_2", "PARTNER_SFTP_NA", 0.09, 0.06),
    ("CRZ-ROYAL", "Royal Caribbean", "CRUISE", "TIER_2", "PARTNER_SFTP_NA", 0.08, 0.03),
]

CHANNELS = ["MOBILE", "WEB", "AGENCY", "CORPORATE"]
CHANNEL_WEIGHTS = [0.42, 0.35, 0.15, 0.08]

PRODUCT_TYPES_BY_CATEGORY = {
    "AIRLINE": ("FLIGHT", "PACKAGE"),
    "HOTEL": ("HOTEL", "PACKAGE"),
    "CAR": ("CAR",),
    "CRUISE": ("PACKAGE",),
}

AIRPORTS = ["BLR", "DEL", "BOM", "DXB", "SIN", "LHR", "FRA", "JFK", "SFO", "MAA", "GOI", "SYD"]
CURRENCIES_BY_REGION = {
    "PARTNER_SFTP_APAC": ["INR", "USD", "SGD"],
    "PARTNER_SFTP_EMEA": ["AED", "USD", "EUR"],
    "PARTNER_SFTP_EU": ["EUR", "GBP", "USD"],
    "PARTNER_SFTP_NA": ["USD", "CAD"],
}

SLA_CONFIG_ROWS = [
    {
        "feed_name": "booking_events",
        "file_format": "jsonl",
        "freshness_sla_minutes": 60,
        "max_null_rate_pct": 2.0,
        "max_duplicate_rate_pct": 2.0,
        "volume_zscore_threshold": 2.5,
        "fare_zscore_threshold": 2.5,
        "owner_team": "booking-platform-eng",
        "downstream_gold_tables": "jayadheep_r.gold.daily_travel_bookings,jayadheep_r.gold.partner_reconciliation",
    },
    {
        "feed_name": "partner_settlements",
        "file_format": "csv",
        "freshness_sla_minutes": 60,
        "max_null_rate_pct": 1.5,
        "max_duplicate_rate_pct": 1.5,
        "volume_zscore_threshold": 2.5,
        "fare_zscore_threshold": 2.5,
        "owner_team": "partner-finance-ops",
        "downstream_gold_tables": "jayadheep_r.gold.partner_reconciliation,jayadheep_r.gold.data_trust_status",
    },
]

FAULT_SCENARIOS = (
    "volume_null_spike",
    "dist_and_duplicates",
    "schema_drift",
    "freshness_breach",
)


@dataclass
class LandingSummary:
    """Summary of generated synthetic files for manifest and logging."""

    base_path: str
    baseline_days: int
    total_booking_events: int
    total_partner_settlements: int
    fault_scenarios: dict[str, dict[str, int]]


def _build_partner_df() -> pd.DataFrame:
    rows = []
    for code, name, cat, tier, sftp, comm_rate, weight in PARTNERS:
        rows.append(
            {
                "partner_code": code,
                "partner_name": name,
                "category": cat,
                "partner_tier": tier,
                "source_system": sftp,
                "default_commission_rate": comm_rate,
                "volume_weight": weight,
                "sla_minutes": 60,
            }
        )
    return pd.DataFrame(rows)


def _fare_for_product(rng: np.random.Generator, product_type: str) -> float:
    if product_type == "FLIGHT":
        val = float(rng.lognormal(mean=5.85, sigma=0.45))
    elif product_type == "HOTEL":
        val = float(rng.lognormal(mean=5.35, sigma=0.42))
    elif product_type == "PACKAGE":
        val = float(rng.lognormal(mean=6.65, sigma=0.40))
    else:  # CAR
        val = float(rng.lognormal(mean=4.65, sigma=0.35))
    return round(min(max(val, 35.0), 8500.0), 2)


def generate_day_batches(
    batch_dt: date,
    rng: np.random.Generator,
    fake: Faker,
    booking_seq_start: int,
    settlement_seq_start: int,
    scenario: str | None = None,
) -> tuple[list[dict[str, Any]], pd.DataFrame, int, int]:
    """Generate one day of booking_events (JSONL records) and partner_settlements (DataFrame)."""
    is_weekend = batch_dt.weekday() >= 5
    base_count = 410 if is_weekend else 340
    # Deterministic small daily variance
    daily_count = int(base_count + rng.integers(-18, 19))

    if scenario == "volume_null_spike":
        daily_count = int(daily_count * 2.8)

    partner_codes = [p[0] for p in PARTNERS]
    partner_weights = np.array([p[6] for p in PARTNERS])
    partner_weights = partner_weights / partner_weights.sum()
    partner_map = {p[0]: p for p in PARTNERS}

    batch_date_str = batch_dt.isoformat()
    day_anchor = datetime(batch_dt.year, batch_dt.month, batch_dt.day, 10, 0, 0, tzinfo=timezone.utc)

    booking_records: list[dict[str, Any]] = []
    confirmed_for_settlement: list[dict[str, Any]] = []

    b_seq = booking_seq_start
    for i in range(daily_count):
        b_seq += 1
        p_code = str(rng.choice(partner_codes, p=partner_weights))
        _, p_name, cat, _, sftp, comm_rate, _ = partner_map[p_code]

        product_choices = PRODUCT_TYPES_BY_CATEGORY[cat]
        product_type = (
            product_choices[0]
            if len(product_choices) == 1
            else str(rng.choice(product_choices, p=[0.8, 0.2]))
        )
        channel = str(rng.choice(CHANNELS, p=CHANNEL_WEIGHTS))
        origin = str(rng.choice(AIRPORTS))
        dest_choices = [a for a in AIRPORTS if a != origin]
        dest = str(rng.choice(dest_choices))

        status = str(rng.choice(["CONFIRMED", "MODIFIED", "CANCELLED"], p=[0.83, 0.10, 0.07]))
        fare_usd = _fare_for_product(rng, product_type)
        tax_usd = round(fare_usd * float(rng.uniform(0.10, 0.15)), 2)
        currency = str(rng.choice(CURRENCIES_BY_REGION[sftp]))

        # Realistic ~1.5% late arrivals in baseline (event_ts 2-3 days old arriving in today's batch)
        if scenario is None and rng.random() < 0.015:
            lag_hours = int(rng.integers(36, 72))
            event_ts = day_anchor - timedelta(hours=lag_hours, minutes=int(rng.integers(0, 60)))
        else:
            offset_min = int(rng.integers(0, 55))
            event_ts = day_anchor - timedelta(minutes=offset_min)

        dep_date = (batch_dt + timedelta(days=int(rng.integers(2, 65)))).isoformat()
        booking_id = f"BKG-{batch_dt.strftime('%Y%m%d')}-{b_seq:06d}"
        event_id = f"EVT-{batch_dt.strftime('%Y%m%d')}-{b_seq:06d}"
        customer_id: str | None = f"CUST-{int(rng.integers(10000, 99999))}"

        rec: dict[str, Any] = {
            "event_id": event_id,
            "booking_id": booking_id,
            "customer_id": customer_id,
            "channel": channel,
            "product_type": product_type,
            "origin_code": origin,
            "destination_code": dest,
            "partner_code": p_code,
            "booking_status": status,
            "fare_usd": fare_usd,
            "tax_usd": tax_usd,
            "currency": currency,
            "event_ts": event_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "departure_date": dep_date,
            "schema_version": "v1.0",
            "batch_date": batch_date_str,
        }

        # Fault Scenario 1: volume_null_spike (concentrated on AIR-INDIGO)
        if scenario == "volume_null_spike" and p_code == "AIR-INDIGO" and rng.random() < 0.72:
            rec["customer_id"] = None
            if rng.random() < 0.65:
                rec["fare_usd"] = None

        # Fault Scenario 3: schema_drift (evolving source v1.1 on 45% of rows)
        if scenario == "schema_drift" and rng.random() < 0.45:
            rec["schema_version"] = "v1.1"
            rec["loyalty_tier_v2"] = str(rng.choice(["PLATINUM", "GOLD", "SILVER", "BLUE"]))
            rec["total_fare_amt"] = rec.pop("fare_usd")

        booking_records.append(rec)

        if status != "CANCELLED":
            confirmed_for_settlement.append(
                {
                    "booking_id": booking_id,
                    "partner_code": p_code,
                    "partner_name": p_name,
                    "comm_rate": comm_rate,
                    "gross_amount_usd": round(fare_usd + tax_usd, 2),
                    "source_system": sftp,
                }
            )

    # Baseline realistic ~0.5% accidental duplicate events (tests Silver idempotent deduplication)
    if scenario is None and len(booking_records) > 20:
        dup_indices = rng.choice(len(booking_records), size=max(1, len(booking_records) // 180), replace=False)
        for idx in dup_indices:
            booking_records.append(dict(booking_records[int(idx)]))

    # Build partner_settlements (~82% of non-cancelled bookings settle in current batch)
    settlement_rows: list[dict[str, Any]] = []
    s_seq = settlement_seq_start
    batch_ts = day_anchor + timedelta(minutes=18)
    if scenario == "freshness_breach":
        # Delayed 195 minutes past SLA
        batch_ts = day_anchor + timedelta(minutes=195)

    for item in confirmed_for_settlement:
        if rng.random() > 0.85:
            continue
        s_seq += 1
        gross = float(item["gross_amount_usd"])
        comm = round(gross * float(item["comm_rate"]), 2)
        net = round(gross - comm, 2)
        stl_status = str(rng.choice(["SETTLED", "PENDING", "DISPUTED"], p=[0.84, 0.13, 0.03]))

        s_row = {
            "settlement_id": f"STL-{batch_dt.strftime('%Y%m%d')}-{s_seq:06d}",
            "booking_id": item["booking_id"],
            "partner_code": item["partner_code"],
            "partner_name": item["partner_name"],
            "invoice_date": batch_date_str,
            "gross_amount_usd": gross,
            "commission_usd": comm,
            "net_payable_usd": net,
            "settlement_status": stl_status,
            "batch_ts": batch_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "source_system": item["source_system"],
            "batch_date": batch_date_str,
        }

        # Fault Scenario 2: dist_and_duplicates (distribution shift + negative payouts on HTL-MARRIOTT)
        if scenario == "dist_and_duplicates" and item["partner_code"] == "HTL-MARRIOTT" and rng.random() < 0.70:
            if rng.random() < 0.55:
                s_row["net_payable_usd"] = round(-abs(net), 2)
                s_row["gross_amount_usd"] = round(-abs(gross), 2)
            else:
                s_row["gross_amount_usd"] = round(gross * 11.5, 2)
                s_row["net_payable_usd"] = round(s_row["gross_amount_usd"] - comm, 2)

        settlement_rows.append(s_row)

    # Fault Scenario 2: inject 35% duplicate batch replay
    if scenario == "dist_and_duplicates" and settlement_rows:
        replay_n = max(5, int(len(settlement_rows) * 0.35))
        replay_indices = rng.choice(len(settlement_rows), size=replay_n, replace=True)
        for idx in replay_indices:
            settlement_rows.append(dict(settlement_rows[int(idx)]))
    elif scenario is None and len(settlement_rows) > 30:
        # Minor realistic duplicate in baseline (~0.5%)
        settlement_rows.append(dict(settlement_rows[0]))

    settlements_df = pd.DataFrame(settlement_rows)
    return booking_records, settlements_df, b_seq, s_seq


def _write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


def _write_csv(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)


def generate_all_datasets(
    output_root: Path,
    start_date: date = date(2026, 12, 4),
    baseline_days: int = 15,
    seed: int = SEED,
) -> LandingSummary:
    """Generate reference data, 15 baseline/happy-path days, and 4 Day-16 fault scenarios."""
    rng = np.random.default_rng(seed)
    fake = Faker()
    Faker.seed(seed)

    # 1. Reference metadata files
    ref_dir = output_root / "reference"
    _write_csv(ref_dir / "partner_sla_master.csv", pd.DataFrame(SLA_CONFIG_ROWS))
    _write_csv(ref_dir / "dim_partners.csv", _build_partner_df())

    # 2. Baseline (Days 1..14) + Happy Path (Day 15: 2026-12-18)
    total_bookings = 0
    total_settlements = 0
    b_seq = 0
    s_seq = 0

    for offset in range(baseline_days):
        batch_dt = start_date + timedelta(days=offset)
        b_date_str = batch_dt.isoformat()
        bookings, settlements_df, b_seq, s_seq = generate_day_batches(
            batch_dt=batch_dt,
            rng=rng,
            fake=fake,
            booking_seq_start=b_seq,
            settlement_seq_start=s_seq,
            scenario=None,
        )
        _write_jsonl(
            output_root / "booking_events" / f"batch_date={b_date_str}" / f"booking_events_{b_date_str}.jsonl",
            bookings,
        )
        _write_csv(
            output_root / "partner_settlements" / f"batch_date={b_date_str}" / f"partner_settlements_{b_date_str}.csv",
            settlements_df,
        )
        total_bookings += len(bookings)
        total_settlements += len(settlements_df)

    # 3. Controlled Fault Scenarios on Day 16 (2026-12-19)
    fault_dt = start_date + timedelta(days=baseline_days)
    fault_date_str = fault_dt.isoformat()
    fault_counts: dict[str, dict[str, int]] = {}

    for scenario in FAULT_SCENARIOS:
        bookings, settlements_df, b_seq, s_seq = generate_day_batches(
            batch_dt=fault_dt,
            rng=rng,
            fake=fake,
            booking_seq_start=b_seq,
            settlement_seq_start=s_seq,
            scenario=scenario,
        )
        scen_dir = output_root / "fault_scenarios" / scenario
        _write_jsonl(
            scen_dir / "booking_events" / f"batch_date={fault_date_str}" / f"booking_events_{fault_date_str}.jsonl",
            bookings,
        )
        _write_csv(
            scen_dir / "partner_settlements" / f"batch_date={fault_date_str}" / f"partner_settlements_{fault_date_str}.csv",
            settlements_df,
        )
        fault_counts[scenario] = {
            "booking_events": len(bookings),
            "partner_settlements": len(settlements_df),
        }

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "seed": seed,
        "base_path": str(output_root),
        "baseline_start_date": start_date.isoformat(),
        "happy_path_date": (start_date + timedelta(days=baseline_days - 1)).isoformat(),
        "fault_injection_date": fault_date_str,
        "baseline_days": baseline_days,
        "total_booking_events_baseline": total_bookings,
        "total_partner_settlements_baseline": total_settlements,
        "fault_scenarios": fault_counts,
    }
    output_root.mkdir(parents=True, exist_ok=True)
    (output_root / "_landing_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    return LandingSummary(
        base_path=str(output_root),
        baseline_days=baseline_days,
        total_booking_events=total_bookings,
        total_partner_settlements=total_settlements,
        fault_scenarios=fault_counts,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic Travel raw data for DE-057.")
    parser.add_argument(
        "--output-root",
        default="data/sample",
        help="Target directory (local path or /Volumes/<catalog>/bronze/raw_landing)",
    )
    parser.add_argument("--start-date", default="2026-12-04", help="Baseline start date (YYYY-MM-DD)")
    parser.add_argument("--baseline-days", type=int, default=15, help="Number of baseline+happy-path days")
    parser.add_argument("--seed", type=int, default=SEED, help="Random seed")
    args = parser.parse_args()

    summary = generate_all_datasets(
        output_root=Path(args.output_root),
        start_date=date.fromisoformat(args.start_date),
        baseline_days=args.baseline_days,
        seed=args.seed,
    )
    print(
        f"Landed {summary.baseline_days} baseline days "
        f"({summary.total_booking_events} booking_events, "
        f"{summary.total_partner_settlements} partner_settlements) "
        f"and {len(summary.fault_scenarios)} fault scenarios at {summary.base_path}"
    )


if __name__ == "__main__":
    main()
