"""FastAPI backend for DE-057 Travel Guard Anomaly Triage Suite."""

from __future__ import annotations

import math
import time
from pathlib import Path
from typing import Any

import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from db import (
    DEFAULT_CATALOG,
    DEFAULT_EXPERIMENT_ID,
    DEFAULT_HOST,
    DEFAULT_WAREHOUSE_ID,
    DEFAULT_WORKSPACE_ID,
    execute_sql,
    extract_feature_breakdown,
    format_trace_url,
    load_actions_audit,
    load_batch_health,
    load_forecasts,
    load_incidents,
    load_model_validation,
    load_quarantine_sample,
    record_triage_action,
    trace_booking_records,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"
CACHE_TTL_SECONDS = 30.0
_CACHE: dict[str, tuple[float, Any]] = {}

app = FastAPI(title="DE-057 Travel Guard Triage Suite", version="2.0.0")


class SafeActionRequest(BaseModel):
    incident_id: str = Field(..., min_length=3)
    batch_date: str = Field(..., min_length=8)
    feed_name: str = Field(..., min_length=3)
    action_type: str = Field(..., min_length=3)
    execution_mode: str = Field(default="SAFE_DRY_RUN")
    actor_email: str = Field(..., min_length=3)
    justification: str = Field(..., min_length=5)
    affected_records: int = Field(default=0, ge=0)


def _cached(key: str, loader):
    now = time.monotonic()
    entry = _CACHE.get(key)
    if entry and (now - entry[0]) < CACHE_TTL_SECONDS:
        return entry[1]
    val = loader()
    _CACHE[key] = (now, val)
    return val


def _clear_cache() -> None:
    _CACHE.clear()


def _to_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        f = float(val)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError):
        return default


def _to_int(val: Any, default: int = 0) -> int:
    return int(round(_to_float(val, float(default))))


def _to_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in ("true", "1", "yes")


def _clean_records(df: pd.DataFrame, numeric_cols: set[str] | None = None, bool_cols: set[str] | None = None) -> list[dict[str, Any]]:
    if df is None or df.empty:
        return []
    num_set = numeric_cols or set()
    bool_set = bool_cols or set()
    records: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        item: dict[str, Any] = {}
        for col in df.columns:
            v = row[col]
            if col in bool_set:
                item[col] = _to_bool(v)
            elif col in num_set:
                item[col] = _to_float(v, 0.0)
            elif v is None or (isinstance(v, float) and not math.isfinite(v)):
                item[col] = ""
            else:
                item[col] = str(v) if not isinstance(v, (int, float, bool)) else v
        records.append(item)
    return records


def _workspace_links() -> dict[str, str]:
    host = DEFAULT_HOST if DEFAULT_HOST.startswith("http") else f"https://{DEFAULT_HOST}"
    host = host.rstrip("/")
    ws = DEFAULT_WORKSPACE_ID
    return {
        "dashboard_revenue": f"{host}/sql/dashboardsv3/01f1fb74fa08119f95aab79852e522d1/published?o={ws}",
        "dashboard_dq": f"{host}/sql/dashboardsv3/01f1fb7e32e6119680e5bb5a0e3c8375/published?o={ws}",
        "genie": f"{host}/genie/rooms/01f1fb7323e4156a8ba91258000ff0ce?o={ws}",
        "mlflow_experiment": f"{host}/ml/experiments/{DEFAULT_EXPERIMENT_ID}?o={ws}",
        "catalog": DEFAULT_CATALOG,
        "warehouse_id": DEFAULT_WAREHOUSE_ID,
    }


def _load_top_partner_risk() -> dict[str, Any]:
    df = execute_sql(
        f"""
        SELECT partner_code, COUNT(*) AS rows_cnt,
               ROUND(SUM(amount_usd_at_risk), 2) AS usd_risk,
               MAX(primary_rule_failed) AS top_rule
        FROM `{DEFAULT_CATALOG}`.`ops`.`quarantine_records`
        GROUP BY partner_code
        ORDER BY usd_risk DESC, rows_cnt DESC
        LIMIT 1
        """
    )
    if df.empty:
        return {"partner_code": "NONE", "rows_cnt": 0, "usd_risk": 0.0, "top_rule": "CLEAN"}
    r = df.iloc[0]
    return {
        "partner_code": str(r["partner_code"]),
        "rows_cnt": _to_int(r["rows_cnt"]),
        "usd_risk": _to_float(r["usd_risk"]),
        "top_rule": str(r["top_rule"]),
    }


@app.get("/")
def serve_home():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health")
def health_check():
    return {"status": "ok", "catalog": DEFAULT_CATALOG, "warehouse_id": DEFAULT_WAREHOUSE_ID}


@app.post("/api/refresh")
def refresh_cache():
    _clear_cache()
    return {"refreshed": True}


@app.get("/api/overview")
def get_overview():
    def _build():
        health_raw = load_batch_health()
        forecasts_raw = load_forecasts()
        incidents_raw = load_incidents()
        top_partner = _load_top_partner_risk()

        health = _clean_records(
            health_raw,
            numeric_cols={
                "dq_pass_rate_pct",
                "raw_row_count",
                "clean_row_count",
                "quarantined_row_count",
                "quarantined_amount_usd",
                "duplicate_row_count",
                "null_critical_count",
                "rescued_schema_drift_count",
                "max_freshness_lag_min",
                "freshness_sla_minutes",
                "anomaly_score",
            },
            bool_cols={"freshness_breach_flag", "is_anomaly"},
        )
        for h in health:
            h["feature_breakdown"] = extract_feature_breakdown(h.get("feature_contributions_json")).to_dict("records")
            h["mlflow_trace_url"] = format_trace_url(DEFAULT_EXPERIMENT_ID, str(h.get("mlflow_trace_id", "")))

        forecasts = _clean_records(
            forecasts_raw,
            numeric_cols={
                "actual_row_count",
                "predicted_row_count",
                "predicted_lower_bound",
                "predicted_upper_bound",
                "volume_residual_pct",
                "predicted_risk_score",
            },
            bool_cols={"is_future_forecast", "surge_band_breach"},
        )

        incidents = _clean_records(
            incidents_raw,
            numeric_cols={"anomaly_score", "quarantined_row_count", "quarantined_amount_usd"},
        )
        for inc in incidents:
            inc["mlflow_trace_url"] = format_trace_url(DEFAULT_EXPERIMENT_ID, str(inc.get("mlflow_trace_id", "")))

        total_raw = sum(h["raw_row_count"] for h in health)
        total_clean = sum(h["clean_row_count"] for h in health)
        pass_rate = round((total_clean / max(total_raw, 1.0)) * 100.0, 2)
        total_quar = sum(int(h["quarantined_row_count"]) for h in health)
        total_usd_risk = round(sum(h["quarantined_amount_usd"] for h in health), 2)
        hold_batches = sum(1 for h in health if h["trust_status"] == "HOLD")
        open_incidents = sum(1 for i in incidents if i["incident_status"] == "OPEN")
        schema_drift_rows = sum(int(h["rescued_schema_drift_count"]) for h in health)
        max_lag = max((h["max_freshness_lag_min"] for h in health), default=0.0)
        peak_batch = max(health, key=lambda x: x["anomaly_score"], default=None)

        briefings = [
            {
                "icon": "alert",
                "title": (
                    f"Peak anomaly: {peak_batch['batch_date']} · {peak_batch['feed_name']}"
                    if peak_batch and peak_batch["anomaly_score"] >= 60
                    else "Baseline steady: All batches healthy"
                ),
                "detail": (
                    f"Score {peak_batch['anomaly_score']:.1f}/100 ({peak_batch['anomaly_pattern']}) — {peak_batch['top_contributing_signals']}"
                    if peak_batch
                    else "No batches evaluated yet."
                ),
            },
            {
                "icon": "shield",
                "title": (
                    f"Top impacted partner: {top_partner['partner_code']}"
                    if top_partner["rows_cnt"] > 0
                    else "Partner SLAs: 100% compliant"
                ),
                "detail": (
                    f"{top_partner['rows_cnt']} quarantined rows (${top_partner['usd_risk']:,.2f} at risk) under {top_partner['top_rule']}"
                    if top_partner["rows_cnt"] > 0
                    else "Zero quarantined records across all 8 travel partners."
                ),
            },
            {
                "icon": "clock",
                "title": f"Schema drift & SLA: {schema_drift_rows} rescued · {max_lag:.0f}m peak lag",
                "detail": f"{hold_batches} batch(es) isolated on HOLD out of {len(health)} evaluated (60m SLA cutoff).",
            },
        ]

        return {
            "kpis": {
                "dq_pass_rate_pct": pass_rate,
                "total_raw_rows": int(total_raw),
                "total_batches": len(health),
                "quarantined_records": total_quar,
                "revenue_at_risk_usd": total_usd_risk,
                "hold_batches": hold_batches,
                "open_incidents": open_incidents,
                "total_incidents": len(incidents),
                "peak_anomaly_score": round(max((h["anomaly_score"] for h in health), default=0.0), 1),
            },
            "briefings": briefings,
            "batch_health": health,
            "forecasts": forecasts,
            "incidents": incidents,
            "links": _workspace_links(),
        }

    try:
        return JSONResponse(_cached("overview", _build))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/incidents")
def get_incidents():
    def _build():
        incidents = _clean_records(
            load_incidents(),
            numeric_cols={"anomaly_score", "quarantined_row_count", "quarantined_amount_usd"},
        )
        health = _clean_records(
            load_batch_health(),
            numeric_cols={"anomaly_score", "quarantined_row_count", "quarantined_amount_usd"},
        )
        health_map = {(h["batch_date"], h["feed_name"]): h for h in health}
        for inc in incidents:
            inc["mlflow_trace_url"] = format_trace_url(DEFAULT_EXPERIMENT_ID, str(inc.get("mlflow_trace_id", "")))
            h = health_map.get((inc["batch_date"], inc["feed_name"]), {})
            inc["feature_breakdown"] = extract_feature_breakdown(h.get("feature_contributions_json")).to_dict("records")
        return {"incidents": incidents}

    try:
        return JSONResponse(_cached("incidents", _build))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/quarantine")
def get_quarantine(
    batch_date: str | None = Query(default=None),
    feed_name: str | None = Query(default=None),
    limit: int = Query(default=150, ge=1, le=500),
):
    try:
        df = load_quarantine_sample(batch_date=batch_date, feed_name=feed_name, limit=limit)
        rows = _clean_records(df, numeric_cols={"amount_usd_at_risk"})
        return {"rows": rows, "count": len(rows)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/traceability")
def get_traceability(
    q: str = Query(default=""),
    partner_code: str = Query(default="ALL"),
    reconciliation_status: str = Query(default="ALL"),
    batch_date: str = Query(default="ALL"),
    limit: int = Query(default=100, ge=1, le=300),
):
    try:
        df = trace_booking_records(
            booking_query=q,
            partner_code=partner_code,
            recon_status=reconciliation_status,
            batch_date=batch_date,
            limit=limit,
        )
        rows = _clean_records(
            df,
            numeric_cols={"booking_gross_usd", "settled_gross_usd", "net_payable_usd", "fare_variance_usd"},
            bool_cols={"_is_late_arrival"},
        )
        return {"rows": rows, "count": len(rows)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/governance")
def get_governance():
    def _build():
        actions = _clean_records(load_actions_audit(), numeric_cols={"affected_records"})
        models = _clean_records(
            load_model_validation(),
            numeric_cols={
                "precision_score",
                "recall_score",
                "f1_score",
                "false_positive_rate",
                "forecast_mae_rows",
                "forecast_mape_pct",
            },
        )
        for m in models:
            m["mlflow_trace_url"] = format_trace_url(DEFAULT_EXPERIMENT_ID, str(m.get("mlflow_trace_id", "")))
        return {"actions": actions, "models": models, "links": _workspace_links()}

    try:
        return JSONResponse(_cached("governance", _build))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/actions")
def post_action(req: SafeActionRequest):
    try:
        res = record_triage_action(
            incident_id=req.incident_id,
            batch_date=req.batch_date,
            feed_name=req.feed_name,
            action_type=req.action_type,
            execution_mode=req.execution_mode,
            actor_email=req.actor_email.strip(),
            justification=req.justification.strip(),
            affected_records=req.affected_records,
        )
        _clear_cache()
        return {"ok": True, **res}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
