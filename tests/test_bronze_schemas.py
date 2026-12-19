"""Unit tests verifying Bronze schemas match generated sample files cleanly."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from pipeline.schemas import (
    BOOKING_EVENTS_FIELDS,
    DIM_PARTNERS_FIELDS,
    PARTNER_SETTLEMENTS_FIELDS,
    PIPELINE_CONFIG_FIELDS,
)

SAMPLE_ROOT = Path(__file__).resolve().parents[1] / "data" / "sample"


def test_bronze_schemas_match_generated_samples() -> None:
    booking_file = SAMPLE_ROOT / "booking_events" / "batch_date=2026-12-18" / "booking_events_2026-12-18.jsonl"
    first_booking = json.loads(booking_file.read_text(encoding="utf-8").splitlines()[0])
    assert set(first_booking.keys()) == {f[0] for f in BOOKING_EVENTS_FIELDS}

    stl_file = SAMPLE_ROOT / "partner_settlements" / "batch_date=2026-12-18" / "partner_settlements_2026-12-18.csv"
    stl_cols = list(pd.read_csv(stl_file, nrows=1).columns)
    assert stl_cols == [f[0] for f in PARTNER_SETTLEMENTS_FIELDS]

    sla_cols = list(pd.read_csv(SAMPLE_ROOT / "reference" / "partner_sla_master.csv", nrows=1).columns)
    assert sla_cols == [f[0] for f in PIPELINE_CONFIG_FIELDS]

    partner_cols = list(pd.read_csv(SAMPLE_ROOT / "reference" / "dim_partners.csv", nrows=1).columns)
    assert partner_cols == [f[0] for f in DIM_PARTNERS_FIELDS]
