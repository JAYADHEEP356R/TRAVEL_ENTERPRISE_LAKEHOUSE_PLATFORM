"""Shared feature engineering and hybrid anomaly scoring primitives for DE-057."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import HuberRegressor
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

DETECTOR_FEATURES = [
    "volume_robust_z",
    "amount_mean_robust_z",
    "null_rate_ratio",
    "duplicate_rate_ratio",
    "quarantine_rate_pct",
    "schema_drift_flag",
    "freshness_sla_ratio",
]

FORECAST_FEATURES = [
    "day_idx",
    "is_weekend",
    "is_booking_feed",
    "booking_x_weekend",
]

BASELINE_ORIGIN_DATE = pd.Timestamp("2026-12-04")


def build_forecast_features(df: pd.DataFrame) -> pd.DataFrame:
    """Build deterministic seasonality + feed design matrix for HuberRegressor."""
    dts = pd.to_datetime(df["batch_date"])
    day_idx = (dts - BASELINE_ORIGIN_DATE).dt.days.astype(float)
    is_weekend = (dts.dt.day_of_week >= 5).astype(float)
    is_booking = (df["feed_name"].astype(str) == "booking_events").astype(float)
    return pd.DataFrame(
        {
            "day_idx": day_idx.to_numpy(dtype=float),
            "is_weekend": is_weekend.to_numpy(dtype=float),
            "is_booking_feed": is_booking.to_numpy(dtype=float),
            "booking_x_weekend": (is_booking * is_weekend).to_numpy(dtype=float),
        },
        index=df.index,
    )


def fit_volume_forecaster(metrics_df: pd.DataFrame) -> HuberRegressor:
    """Fit an outlier-robust HuberRegressor on clean PASS batches."""
    clean = metrics_df[metrics_df["dq_status"] == "PASS"]
    train_df = clean if len(clean) >= 4 else metrics_df
    x_train = build_forecast_features(train_df)
    y_train = train_df["raw_row_count"].astype(float).to_numpy()
    model = HuberRegressor(max_iter=300)
    model.fit(x_train, y_train)
    return model


def _robust_z(value: float, history: np.ndarray, min_scale: float = 1.0) -> float:
    if len(history) < 3:
        return 0.0
    med = float(np.median(history))
    mad = float(np.median(np.abs(history - med)))
    scale = max(1.4826 * mad, abs(med) * 0.05, min_scale)
    return round((float(value) - med) / scale, 3)


def engineer_detector_features(
    metrics_df: pd.DataFrame,
    config_df: pd.DataFrame,
    forecaster: HuberRegressor,
) -> pd.DataFrame:
    """Compute the 7 detector features + expected volume predictions for all batches."""
    cfg_map = config_df.set_index("feed_name").to_dict(orient="index")
    x_fore = build_forecast_features(metrics_df)
    enriched = metrics_df.copy().reset_index(drop=True)
    enriched["_pred_vol"] = np.maximum(0.0, forecaster.predict(x_fore))
    enriched["_vol_resid"] = enriched["raw_row_count"].astype(float) - enriched["_pred_vol"]

    rows: list[dict[str, Any]] = []
    for feed_name, feed_grp in enriched.groupby("feed_name"):
        df = feed_grp.sort_values("batch_date").reset_index(drop=True)
        cfg = cfg_map.get(
            feed_name,
            {
                "freshness_sla_minutes": 60,
                "max_null_rate_pct": 2.0,
                "max_duplicate_rate_pct": 2.0,
                "volume_zscore_threshold": 2.5,
                "fare_zscore_threshold": 2.5,
                "owner_team": "data-platform-eng",
            },
        )
        clean_df = df[df["dq_status"] == "PASS"]
        if len(clean_df) < 3:
            clean_df = df

        clean_resids = clean_df["_vol_resid"].astype(float).to_numpy()
        clean_amts = clean_df["avg_amount_usd"].astype(float).to_numpy()
        resid_std = max(float(np.std(clean_resids)), 12.0)
        band_half_width = max(2.8 * resid_std, 45.0)

        for idx, r in df.iterrows():
            prior_clean = df.iloc[:idx]
            prior_clean = prior_clean[prior_clean["dq_status"] == "PASS"]
            hist_resids = prior_clean["_vol_resid"].astype(float).to_numpy() if len(prior_clean) >= 5 else clean_resids
            hist_amts = prior_clean["avg_amount_usd"].astype(float).to_numpy() if len(prior_clean) >= 5 else clean_amts

            med_r = float(np.median(hist_resids))
            mad_r = float(np.median(np.abs(hist_resids - med_r)))
            vol_z = round((float(r["_vol_resid"]) - med_r) / max(1.4826 * mad_r, 20.0), 3)
            amt_z = _robust_z(float(r["avg_amount_usd"]), hist_amts)
            null_ratio = round(float(r["null_rate_pct"]) / max(float(cfg["max_null_rate_pct"]), 0.1), 3)
            dup_ratio = round(float(r["duplicate_rate_pct"]) / max(float(cfg["max_duplicate_rate_pct"]), 0.1), 3)
            quar_pct = round(100.0 - float(r["dq_pass_rate_pct"]), 3)
            drift_flag = 1.0 if int(r["rescued_schema_drift_count"]) > 0 else 0.0
            fresh_ratio = round(
                float(r["max_freshness_lag_min"]) / max(float(cfg["freshness_sla_minutes"]), 1.0), 3
            )

            rows.append(
                {
                    "batch_date": str(r["batch_date"]),
                    "feed_name": str(feed_name),
                    "raw_row_count": int(r["raw_row_count"]),
                    "dq_status": str(r["dq_status"]),
                    "quarantined_row_count": int(r["quarantined_row_count"]),
                    "quarantined_amount_usd": float(r["quarantined_amount_usd"]),
                    "owner_team": str(r.get("owner_team") or cfg["owner_team"]),
                    "volume_robust_z": vol_z,
                    "amount_mean_robust_z": amt_z,
                    "null_rate_ratio": null_ratio,
                    "duplicate_rate_ratio": dup_ratio,
                    "quarantine_rate_pct": quar_pct,
                    "schema_drift_flag": drift_flag,
                    "freshness_sla_ratio": fresh_ratio,
                    "predicted_row_count": round(float(r["_pred_vol"]), 1),
                    "band_half_width": round(band_half_width, 1),
                }
            )
    return pd.DataFrame(rows)


def fit_anomaly_detector(eng_df: pd.DataFrame) -> Pipeline:
    """Fit StandardScaler + IsolationForest pipeline on clean PASS batches."""
    clean = eng_df[eng_df["dq_status"] == "PASS"]
    train_x = (clean if len(clean) >= 4 else eng_df)[DETECTOR_FEATURES].astype(float)
    pipe = Pipeline(
        [
            ("scaler", StandardScaler()),
            ("iso_forest", IsolationForest(n_estimators=100, contamination=0.05, random_state=42)),
        ]
    )
    pipe.fit(train_x)
    return pipe


def classify_pattern(row: dict[str, Any]) -> str:
    if row["schema_drift_flag"] > 0:
        return "SCHEMA_DRIFT"
    if row["freshness_sla_ratio"] > 1.0:
        return "FRESHNESS_SLA_BREACH"
    if row["null_rate_ratio"] > 1.0 or abs(row["volume_robust_z"]) >= 2.5:
        if row["null_rate_ratio"] > 1.0 and row["volume_robust_z"] >= 2.0:
            return "VOLUME_AND_NULL_SPIKE"
        if row["null_rate_ratio"] > 1.0:
            return "COMPLETENESS_NULL_SPIKE"
        return "VOLUME_SURGE_OR_DROP"
    if row["duplicate_rate_ratio"] > 1.0 or abs(row["amount_mean_robust_z"]) >= 2.5:
        return "DISTRIBUTION_AND_DUPLICATES"
    if row.get("iso_outlier_flag"):
        return "MULTIVARIATE_ANOMALY"
    return "NORMAL"


def top_signals_text(row: dict[str, Any]) -> str:
    signals: list[tuple[float, str]] = [
        (abs(row["volume_robust_z"]) / 2.5, f"volume_z={row['volume_robust_z']:+.2f}"),
        (abs(row["amount_mean_robust_z"]) / 2.5, f"amount_z={row['amount_mean_robust_z']:+.2f}"),
        (row["null_rate_ratio"], f"null_ratio={row['null_rate_ratio']:.2f}x SLA"),
        (row["duplicate_rate_ratio"], f"dup_ratio={row['duplicate_rate_ratio']:.2f}x SLA"),
        (row["quarantine_rate_pct"] / 5.0, f"quarantine={row['quarantine_rate_pct']:.2f}%"),
        (3.0 if row["schema_drift_flag"] > 0 else 0.0, f"schema_drift={int(row['schema_drift_flag'])}"),
        (row["freshness_sla_ratio"], f"freshness={row['freshness_sla_ratio']:.2f}x SLA"),
    ]
    top = sorted([s for s in signals if s[0] >= 0.4], key=lambda x: x[0], reverse=True)[:3]
    if not top:
        return "All 7 telemetry signals within normal baseline envelope"
    return " | ".join(label for _, label in top)


def score_row_signals(
    feats: dict[str, float],
    cfg: dict[str, Any],
    iso_score: float,
    iso_pred: int,
) -> tuple[float, str, bool, str, bool]:
    """Compute bounded 0-100 risk score, risk tier, anomaly flag, and pattern."""
    has_signal_breach = (
        abs(feats["volume_robust_z"]) >= float(cfg["volume_zscore_threshold"])
        or abs(feats["amount_mean_robust_z"]) >= float(cfg["fare_zscore_threshold"])
        or feats["null_rate_ratio"] > 1.0
        or feats["duplicate_rate_ratio"] > 1.0
        or feats["schema_drift_flag"] > 0
        or feats["freshness_sla_ratio"] > 1.0
        or feats["quarantine_rate_pct"] > 0.5
    )
    iso_outlier = bool(iso_pred == -1 and (iso_score < -0.05 or has_signal_breach))

    vol_pts = min(30.0, max(0.0, (abs(feats["volume_robust_z"]) / 2.5) * 22.0))
    amt_pts = min(25.0, max(0.0, (abs(feats["amount_mean_robust_z"]) / 2.5) * 20.0))
    null_pts = min(35.0, feats["null_rate_ratio"] * 22.0 if feats["null_rate_ratio"] > 1.0 else feats["null_rate_ratio"] * 6.0)
    dup_pts = min(30.0, feats["duplicate_rate_ratio"] * 20.0 if feats["duplicate_rate_ratio"] > 1.0 else feats["duplicate_rate_ratio"] * 5.0)
    drift_pts = 45.0 if feats["schema_drift_flag"] > 0 else 0.0
    fresh_pts = (
        min(40.0, (feats["freshness_sla_ratio"] - 1.0) * 28.0 + 25.0)
        if feats["freshness_sla_ratio"] > 1.0
        else feats["freshness_sla_ratio"] * 6.0
    )
    quar_pts = min(25.0, feats["quarantine_rate_pct"] * 2.5)
    iso_bonus = 18.0 if iso_outlier else 0.0

    raw_score = vol_pts + amt_pts + null_pts + dup_pts + drift_pts + fresh_pts + quar_pts + iso_bonus
    if not has_signal_breach and not iso_outlier:
        raw_score = min(raw_score, 26.0)
    anomaly_score = round(min(100.0, raw_score), 2)

    if anomaly_score >= 80.0:
        risk_level = "CRITICAL"
    elif anomaly_score >= 60.0:
        risk_level = "HIGH"
    elif anomaly_score >= 35.0:
        risk_level = "MEDIUM"
    else:
        risk_level = "LOW"

    is_anomaly = bool(anomaly_score >= 50.0 or has_signal_breach)
    enriched = dict(feats)
    enriched["iso_outlier_flag"] = iso_outlier
    pattern = classify_pattern(enriched) if is_anomaly else "NORMAL"
    return anomaly_score, risk_level, is_anomaly, pattern, iso_outlier
