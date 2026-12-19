"""Databricks SQL Warehouse data & governance helpers for DE-057 Triage App."""

from __future__ import annotations

import json
import os
import time
import uuid
from functools import lru_cache
from typing import Any

import pandas as pd

DEFAULT_CATALOG = os.environ.get("CATALOG", "jayadheep_r")
DEFAULT_WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "669a4420d259b98d")
DEFAULT_WORKSPACE_ID = os.environ.get("DATABRICKS_WORKSPACE_ID", "7474644116043573")
DEFAULT_EXPERIMENT_ID = os.environ.get("MLFLOW_EXPERIMENT_ID", "3902531701027202")
DEFAULT_HOST = os.environ.get("DATABRICKS_HOST", "https://diggibyte.databricks.com")

ACTION_TO_INCIDENT_STATUS = {
    "DRY_RUN_QUARANTINE_REPLAY": "APPROVED_SAFE_ACTION",
    "HOLD_DOWNSTREAM_PUBLISH": "HOLD_ENFORCED",
    "ACKNOWLEDGE_AND_ROUTE": "ACKNOWLEDGED",
    "MARK_RESOLVED": "RESOLVED",
}

FEATURE_DISPLAY_NAMES = {
    "volume_robust_z": "Volume Residual Z-Score",
    "amount_mean_robust_z": "Mean Amount Shift Z-Score",
    "null_rate_ratio": "Null Rate / SLA Ratio",
    "duplicate_rate_ratio": "Duplicate Rate / SLA Ratio",
    "freshness_sla_ratio": "Freshness Lag % of SLA",
    "schema_drift_flag": "Schema Drift Rescued Flag",
    "isolation_forest_score": "Isolation Forest Score",
}


def escape_sql_str(value: str) -> str:
    """Escape a string literal safely for SQL statement construction."""
    return str(value).replace("\\", "\\\\").replace("'", "''").replace("\n", " ").replace("\r", " ")


def action_to_incident_status(action_type: str) -> str:
    """Map an operator action type to the resulting incident_status."""
    return ACTION_TO_INCIDENT_STATUS.get(action_type, "APPROVED_SAFE_ACTION")


def format_trace_url(
    experiment_id: str,
    trace_id: str,
    host: str = DEFAULT_HOST,
    workspace_id: str = DEFAULT_WORKSPACE_ID,
) -> str:
    """Format a clickable Databricks MLflow 3 Trace UI URL."""
    if not trace_id or trace_id in ("local", "pending"):
        return ""
    host_url = host if host.startswith("http") else f"https://{host}"
    browser_id = trace_id.rsplit("/", 1)[-1] if trace_id.startswith("trace:/") else trace_id
    return f"{host_url.rstrip('/')}/ml/experiments/{experiment_id}/traces/{browser_id}?o={workspace_id}"


def extract_feature_breakdown(feature_json: str | None) -> pd.DataFrame:
    """Parse feature_contributions_json into a tidy DataFrame for plotting."""
    if not feature_json:
        return pd.DataFrame(columns=["feature", "label", "value"])
    try:
        raw = json.loads(feature_json)
    except Exception:
        return pd.DataFrame(columns=["feature", "label", "value"])
    rows = []
    for k, label in FEATURE_DISPLAY_NAMES.items():
        if k in raw:
            try:
                val = float(raw[k])
            except (TypeError, ValueError):
                val = 0.0
            rows.append({"feature": k, "label": label, "value": val})
    return pd.DataFrame(rows)


@lru_cache(maxsize=1)
def get_workspace_client():
    """Return a WorkspaceClient using Databricks Apps SP auth (or local CLI profile)."""
    from databricks.sdk import WorkspaceClient

    profile = os.environ.get("DATABRICKS_CONFIG_PROFILE")
    if profile and not os.environ.get("DATABRICKS_CLIENT_ID"):
        return WorkspaceClient(profile=profile)
    return WorkspaceClient()


def execute_sql(statement: str, warehouse_id: str | None = None) -> pd.DataFrame:
    """Execute SQL on the configured Databricks SQL Warehouse and return a DataFrame."""
    from databricks.sdk.service.sql import StatementState

    w = get_workspace_client()
    wh_id = warehouse_id or os.environ.get("DATABRICKS_WAREHOUSE_ID") or DEFAULT_WAREHOUSE_ID
    resp = w.statement_execution.execute_statement(
        warehouse_id=wh_id,
        statement=statement,
        wait_timeout="30s",
    )

    state = resp.status.state if resp.status else None
    while state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(1.0)
        resp = w.statement_execution.get_statement(resp.statement_id)
        state = resp.status.state if resp.status else None

    if state != StatementState.SUCCEEDED:
        err = resp.status.error.message if (resp.status and resp.status.error) else str(state)
        raise RuntimeError(f"SQL execution failed ({state}): {err}")

    cols = [c.name for c in resp.manifest.schema.columns] if (resp.manifest and resp.manifest.schema and resp.manifest.schema.columns) else []
    data = resp.result.data_array if (resp.result and resp.result.data_array) else []
    if not cols:
        return pd.DataFrame()
    return pd.DataFrame(data, columns=cols)


def load_incidents(catalog: str = DEFAULT_CATALOG) -> pd.DataFrame:
    return execute_sql(
        f"""
        SELECT incident_id, batch_date, feed_name, severity,
               CAST(anomaly_score AS DOUBLE) AS anomaly_score,
               anomaly_pattern, owner_team,
               CAST(quarantined_row_count AS BIGINT) AS quarantined_row_count,
               CAST(quarantined_amount_usd AS DOUBLE) AS quarantined_amount_usd,
               downstream_gold_tables, top_contributing_signals,
               root_cause_category, ai_evidence_summary,
               recommended_next_action, incident_status,
               ai_model_used, mlflow_run_id, mlflow_trace_id, created_at
        FROM `{catalog}`.`ops`.`triage_incidents`
        ORDER BY batch_date DESC, anomaly_score DESC
        """
    )


def load_batch_health(catalog: str = DEFAULT_CATALOG) -> pd.DataFrame:
    return execute_sql(
        f"""
        SELECT d.batch_date, d.feed_name,
               CASE WHEN d.dq_status = 'PASS' AND d.quarantined_row_count = 0 AND d.freshness_breach_flag = false
                    THEN 'TRUSTED' ELSE 'HOLD' END AS trust_status,
               d.dq_status,
               CAST(d.dq_pass_rate_pct AS DOUBLE) AS dq_pass_rate_pct,
               CAST(d.raw_row_count AS BIGINT) AS raw_row_count,
               CAST(d.clean_row_count AS BIGINT) AS clean_row_count,
               CAST(d.quarantined_row_count AS BIGINT) AS quarantined_row_count,
               CAST(d.quarantined_amount_usd AS DOUBLE) AS quarantined_amount_usd,
               CAST(d.duplicate_row_count AS BIGINT) AS duplicate_row_count,
               CAST(d.null_critical_count AS BIGINT) AS null_critical_count,
               CAST(d.rescued_schema_drift_count AS BIGINT) AS rescued_schema_drift_count,
               CAST(d.max_freshness_lag_min AS DOUBLE) AS max_freshness_lag_min,
               CAST(d.freshness_sla_minutes AS INT) AS freshness_sla_minutes,
               CAST(d.freshness_breach_flag AS BOOLEAN) AS freshness_breach_flag,
               CAST(COALESCE(a.anomaly_score, 0.0) AS DOUBLE) AS anomaly_score,
               COALESCE(a.risk_level, 'LOW') AS risk_level,
               COALESCE(a.is_anomaly, false) AS is_anomaly,
               COALESCE(a.anomaly_pattern, 'NORMAL_BASELINE') AS anomaly_pattern,
               COALESCE(a.top_contributing_signals, 'baseline') AS top_contributing_signals,
               a.feature_contributions_json,
               COALESCE(a.mlflow_run_id, '') AS mlflow_run_id,
               COALESCE(a.mlflow_trace_id, '') AS mlflow_trace_id,
               d.owner_team, d.downstream_gold_tables
        FROM `{catalog}`.`ops`.`batch_dq_metrics` d
        LEFT JOIN `{catalog}`.`ops`.`anomaly_scores` a
          ON d.batch_date = a.batch_date AND d.feed_name = a.feed_name
        ORDER BY d.batch_date DESC, d.feed_name
        """
    )


def load_forecasts(catalog: str = DEFAULT_CATALOG) -> pd.DataFrame:
    return execute_sql(
        f"""
        SELECT batch_date, feed_name,
               CAST(is_future_forecast AS BOOLEAN) AS is_future_forecast,
               CAST(actual_row_count AS DOUBLE) AS actual_row_count,
               CAST(predicted_row_count AS DOUBLE) AS predicted_row_count,
               CAST(predicted_lower_bound AS DOUBLE) AS predicted_lower_bound,
               CAST(predicted_upper_bound AS DOUBLE) AS predicted_upper_bound,
               CAST(volume_residual_pct AS DOUBLE) AS volume_residual_pct,
               CAST(surge_band_breach AS BOOLEAN) AS surge_band_breach,
               CAST(predicted_risk_score AS DOUBLE) AS predicted_risk_score,
               forecaster_model_version, mlflow_trace_id
        FROM `{catalog}`.`ops`.`volume_forecasts`
        ORDER BY batch_date ASC, feed_name
        """
    )


def load_quarantine_sample(
    batch_date: str | None = None,
    feed_name: str | None = None,
    limit: int = 100,
    catalog: str = DEFAULT_CATALOG,
) -> pd.DataFrame:
    clauses = []
    if batch_date:
        clauses.append(f"batch_date = '{escape_sql_str(batch_date)}'")
    if feed_name:
        clauses.append(f"feed_name = '{escape_sql_str(feed_name)}'")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return execute_sql(
        f"""
        SELECT batch_date, feed_name, partner_code, record_key,
               primary_rule_failed, dq_errors, rescued_data,
               CAST(amount_usd_at_risk AS DOUBLE) AS amount_usd_at_risk,
               _source_file, _record_hash, quarantine_status, quarantined_at
        FROM `{catalog}`.`ops`.`quarantine_records`
        {where}
        ORDER BY quarantined_at DESC
        LIMIT {int(limit)}
        """
    )


def trace_booking_records(
    booking_query: str = "",
    partner_code: str = "ALL",
    recon_status: str = "ALL",
    batch_date: str = "ALL",
    limit: int = 100,
    catalog: str = DEFAULT_CATALOG,
) -> pd.DataFrame:
    clauses = []
    if booking_query.strip():
        q = escape_sql_str(booking_query.strip())
        clauses.append(f"(UPPER(booking_id) LIKE UPPER('%{q}%') OR UPPER(COALESCE(settlement_id, '')) LIKE UPPER('%{q}%'))")
    if partner_code != "ALL":
        clauses.append(f"partner_code = '{escape_sql_str(partner_code)}'")
    if recon_status != "ALL":
        clauses.append(f"reconciliation_status = '{escape_sql_str(recon_status)}'")
    if batch_date != "ALL":
        clauses.append(f"batch_date = '{escape_sql_str(batch_date)}'")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return execute_sql(
        f"""
        SELECT booking_id, event_id, batch_date, partner_code, partner_name,
               category, channel, product_type, origin_code, destination_code,
               booking_status, CAST(booking_gross_usd AS DOUBLE) AS booking_gross_usd,
               CAST(_is_late_arrival AS BOOLEAN) AS _is_late_arrival,
               booking_source_file, booking_record_hash,
               settlement_id, settlement_status,
               CAST(gross_amount_usd AS DOUBLE) AS settled_gross_usd,
               CAST(net_payable_usd AS DOUBLE) AS net_payable_usd,
               CAST(fare_variance_usd AS DOUBLE) AS fare_variance_usd,
               settlement_source_file, settlement_record_hash,
               reconciliation_status
        FROM `{catalog}`.`gold`.`booking_traceability`
        {where}
        ORDER BY batch_date DESC, booking_id
        LIMIT {int(limit)}
        """
    )


def load_actions_audit(catalog: str = DEFAULT_CATALOG) -> pd.DataFrame:
    return execute_sql(
        f"""
        SELECT action_id, incident_id, batch_date, feed_name,
               action_type, execution_mode, actor_email,
               justification, CAST(affected_records AS BIGINT) AS affected_records,
               action_status, created_at
        FROM `{catalog}`.`ops`.`triage_actions_audit`
        ORDER BY created_at DESC
        LIMIT 100
        """
    )


def load_model_validation(catalog: str = DEFAULT_CATALOG) -> pd.DataFrame:
    return execute_sql(
        f"""
        SELECT feed_name, detector_model_uri, detector_model_version,
               forecaster_model_uri, forecaster_model_version,
               CAST(precision_score AS DOUBLE) AS precision_score,
               CAST(recall_score AS DOUBLE) AS recall_score,
               CAST(f1_score AS DOUBLE) AS f1_score,
               CAST(false_positive_rate AS DOUBLE) AS false_positive_rate,
               CAST(forecast_mae_rows AS DOUBLE) AS forecast_mae_rows,
               CAST(forecast_mape_pct AS DOUBLE) AS forecast_mape_pct,
               mlflow_run_id, mlflow_trace_id, evaluated_at
        FROM `{catalog}`.`ops`.`model_validation_metrics`
        ORDER BY feed_name
        """
    )


def record_triage_action(
    incident_id: str,
    batch_date: str,
    feed_name: str,
    action_type: str,
    execution_mode: str,
    actor_email: str,
    justification: str,
    affected_records: int,
    catalog: str = DEFAULT_CATALOG,
) -> dict[str, str]:
    """Persist an immutable safe approval action and update incident status."""
    action_id = f"ACT-{uuid.uuid4().hex[:10].upper()}"
    new_incident_status = action_to_incident_status(action_type)
    action_status = "COMPLETED_DRY_RUN" if "DRY_RUN" in execution_mode else "EXECUTED_SAFE_GUARD"

    insert_sql = f"""
    INSERT INTO `{catalog}`.`ops`.`triage_actions_audit` (
        action_id, incident_id, batch_date, feed_name, action_type,
        execution_mode, actor_email, justification, affected_records,
        action_status, created_at
    ) VALUES (
        '{escape_sql_str(action_id)}',
        '{escape_sql_str(incident_id)}',
        '{escape_sql_str(batch_date)}',
        '{escape_sql_str(feed_name)}',
        '{escape_sql_str(action_type)}',
        '{escape_sql_str(execution_mode)}',
        '{escape_sql_str(actor_email)}',
        '{escape_sql_str(justification)}',
        {int(affected_records)},
        '{escape_sql_str(action_status)}',
        current_timestamp()
    )
    """
    execute_sql(insert_sql)

    update_sql = f"""
    UPDATE `{catalog}`.`ops`.`triage_incidents`
    SET incident_status = '{escape_sql_str(new_incident_status)}'
    WHERE incident_id = '{escape_sql_str(incident_id)}'
    """
    execute_sql(update_sql)

    return {
        "action_id": action_id,
        "action_status": action_status,
        "incident_status": new_incident_status,
    }
