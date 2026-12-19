"""Unit tests for shared ML features, HuberRegressor forecaster, and IsolationForest detector."""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pandas as pd

from intelligence.anomaly_scorer import score_and_forecast_with_models
from intelligence.mlflow_utils import format_trace_url


def _synthetic_metrics_fixture() -> tuple[pd.DataFrame, pd.DataFrame]:
    config_df = pd.DataFrame(
        [
            {
                "feed_name": "booking_events",
                "freshness_sla_minutes": 60,
                "max_null_rate_pct": 2.0,
                "max_duplicate_rate_pct": 2.0,
                "volume_zscore_threshold": 2.5,
                "fare_zscore_threshold": 2.5,
                "owner_team": "booking-platform-eng",
            }
        ]
    )

    rng = np.random.default_rng(42)
    rows = []
    start = date(2026, 12, 4)
    for d in range(15):
        dt = start + timedelta(days=d)
        base_cnt = 410 if dt.weekday() >= 5 else 340
        raw_cnt = int(base_cnt + rng.integers(-12, 13))
        rows.append(
            {
                "batch_date": dt.isoformat(),
                "feed_name": "booking_events",
                "raw_row_count": raw_cnt,
                "clean_row_count": raw_cnt - 1,
                "quarantined_row_count": 0,
                "quarantined_amount_usd": 0.0,
                "duplicate_row_count": 1,
                "duplicate_rate_pct": round(100.0 / raw_cnt, 2),
                "null_critical_count": 0,
                "null_rate_pct": 0.0,
                "rescued_schema_drift_count": 0,
                "late_arrival_count": 5,
                "avg_amount_usd": round(float(415.0 + rng.normal(0, 8.0)), 2),
                "std_amount_usd": 290.0,
                "max_freshness_lag_min": 0.0,
                "freshness_sla_minutes": 60,
                "freshness_breach_flag": False,
                "dq_pass_rate_pct": 100.0,
                "dq_status": "PASS",
                "owner_team": "booking-platform-eng",
            }
        )
    return pd.DataFrame(rows), config_df


def test_clean_baseline_scores_low_and_forecasts_accurately() -> None:
    metrics_df, config_df = _synthetic_metrics_fixture()
    scores_df, forecasts_df, val_df = score_and_forecast_with_models(metrics_df, config_df)

    assert len(scores_df) == 15
    assert int(scores_df["is_anomaly"].sum()) == 0
    assert (scores_df["risk_level"] == "LOW").all()
    assert len(forecasts_df) == 16
    assert int(forecasts_df["is_future_forecast"].sum()) == 1
    assert float(val_df.iloc[0]["forecast_mape_pct"]) < 10.0
    assert float(val_df.iloc[0]["recall_score"]) >= 0.75
    for df in (scores_df, forecasts_df, val_df):
        assert "mlflow_run_id" in df.columns
        assert "mlflow_trace_id" in df.columns


def test_surge_and_null_fault_flagged_with_high_risk() -> None:
    metrics_df, config_df = _synthetic_metrics_fixture()
    fault_row = {
        "batch_date": "2026-12-19",
        "feed_name": "booking_events",
        "raw_row_count": 1150,
        "clean_row_count": 820,
        "quarantined_row_count": 325,
        "quarantined_amount_usd": 124500.0,
        "duplicate_row_count": 5,
        "duplicate_rate_pct": 0.43,
        "null_critical_count": 320,
        "null_rate_pct": 27.8,
        "rescued_schema_drift_count": 0,
        "late_arrival_count": 4,
        "avg_amount_usd": 418.0,
        "std_amount_usd": 295.0,
        "max_freshness_lag_min": 0.0,
        "freshness_sla_minutes": 60,
        "freshness_breach_flag": False,
        "dq_pass_rate_pct": 71.74,
        "dq_status": "FAIL",
        "owner_team": "booking-platform-eng",
    }
    metrics_df = pd.concat([metrics_df, pd.DataFrame([fault_row])], ignore_index=True)

    scores_df, _, _ = score_and_forecast_with_models(metrics_df, config_df)
    day16 = scores_df[scores_df["batch_date"] == "2026-12-19"].iloc[0]

    assert bool(day16["is_anomaly"]) is True
    assert day16["risk_level"] in ("HIGH", "CRITICAL")
    assert day16["anomaly_pattern"] == "VOLUME_AND_NULL_SPIKE"
    assert bool(day16["surge_band_breach"]) is True
    assert "volume_z=" in day16["top_contributing_signals"]


def test_format_trace_url_supports_uc_and_legacy_ids() -> None:
    uc_url = format_trace_url("12345", "trace:/jayadheep_r.ops/abcdef1234")
    assert uc_url == "https://diggibyte.databricks.com/ml/experiments/12345/traces/abcdef1234?o=7474644116043573"

    legacy_url = format_trace_url("12345", "tr-abc123")
    assert legacy_url == "https://diggibyte.databricks.com/ml/experiments/12345/traces/tr-abc123?o=7474644116043573"
