"""Unit tests for DE-057 Databricks Triage App helpers and FastAPI routes."""

from __future__ import annotations

import sys
from pathlib import Path

APP_DIR = Path(__file__).resolve().parents[1] / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from db import (
    action_to_incident_status,
    escape_sql_str,
    extract_feature_breakdown,
    format_trace_url,
)


def test_escape_sql_str_handles_quotes_and_newlines() -> None:
    cleaned = escape_sql_str("Partner's feed\ndrifted")
    assert cleaned == "Partner''s feed drifted"


def test_action_to_incident_status_mappings() -> None:
    assert action_to_incident_status("DRY_RUN_QUARANTINE_REPLAY") == "APPROVED_SAFE_ACTION"
    assert action_to_incident_status("HOLD_DOWNSTREAM_PUBLISH") == "HOLD_ENFORCED"
    assert action_to_incident_status("ACKNOWLEDGE_AND_ROUTE") == "ACKNOWLEDGED"
    assert action_to_incident_status("MARK_RESOLVED") == "RESOLVED"


def test_format_trace_url_and_feature_breakdown() -> None:
    url = format_trace_url(
        experiment_id="3902531701027202",
        trace_id="trace:/jayadheep_r.ops.3902531701027202/937368cdf22f80926104b4a6ad72862d",
        host="https://diggibyte.databricks.com",
        workspace_id="7474644116043573",
    )
    assert url == "https://diggibyte.databricks.com/ml/experiments/3902531701027202/traces/937368cdf22f80926104b4a6ad72862d?o=7474644116043573"
    assert format_trace_url("3902531701027202", "pending") == ""

    df = extract_feature_breakdown('{"volume_robust_z": 7.5, "schema_drift_flag": 1, "isolation_forest_score": -0.22}')
    assert len(df) == 3
    assert set(df["feature"]) == {"volume_robust_z", "schema_drift_flag", "isolation_forest_score"}


def test_fastapi_static_homepage_and_health() -> None:
    from fastapi.testclient import TestClient
    import server

    client = TestClient(server.app)
    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    assert health_resp.json()["status"] == "ok"

    home_resp = client.get("/")
    assert home_resp.status_code == 200
    assert "TRAVEL GUARD" in home_resp.text
    assert "Executive pulse" in home_resp.text
