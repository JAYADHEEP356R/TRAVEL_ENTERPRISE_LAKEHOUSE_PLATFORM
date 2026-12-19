"""Shared MLflow 3, Unity Catalog Tracing, and Experiment helpers for DE-057."""

from __future__ import annotations

import os
from typing import Any


def _uc_location_matches(trace_location: Any, catalog: str, schema: str) -> bool:
    if trace_location is None:
        return False
    uc = getattr(trace_location, "unity_catalog", None)
    if uc is not None:
        return getattr(uc, "catalog_name", None) == catalog and getattr(uc, "schema_name", None) == schema
    return (
        getattr(trace_location, "catalog_name", None) == catalog
        and getattr(trace_location, "schema_name", None) == schema
    )


def configure_mlflow_experiment(
    experiment_path: str,
    catalog: str,
    schema: str,
    warehouse_id: str,
) -> dict[str, str]:
    """Configure Databricks MLflow 3 tracking, UC registry, and UC trace storage."""
    import mlflow
    from mlflow.entities.trace_location import UnityCatalog
    from mlflow.tracking import MlflowClient

    os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"] = warehouse_id
    mlflow.set_tracking_uri("databricks")
    mlflow.set_registry_uri("databricks-uc")

    client = MlflowClient()
    existing = mlflow.get_experiment_by_name(experiment_path)

    if existing is None:
        exp = mlflow.set_experiment(
            experiment_name=experiment_path,
            trace_location=UnityCatalog(catalog_name=catalog, schema_name=schema),
        )
    else:
        detailed = client.get_experiment(existing.experiment_id)
        trace_loc = getattr(detailed, "trace_location", None) or getattr(existing, "trace_location", None)
        if _uc_location_matches(trace_loc, catalog, schema):
            exp = mlflow.set_experiment(experiment_id=existing.experiment_id)
        elif trace_loc is None:
            exp = mlflow.set_experiment(
                experiment_name=experiment_path,
                trace_location=UnityCatalog(catalog_name=catalog, schema_name=schema),
            )
        else:
            raise RuntimeError(
                f"Experiment {experiment_path} is bound to conflicting trace_location={trace_loc!r}; "
                f"expected UnityCatalog({catalog}.{schema})."
            )

    resolved_loc = getattr(exp, "trace_location", None)
    if resolved_loc is None:
        resolved_loc = getattr(client.get_experiment(exp.experiment_id), "trace_location", None)

    return {
        "experiment_id": str(exp.experiment_id),
        "mlflow_version": str(mlflow.__version__),
        "trace_location": str(resolved_loc or ""),
    }


def flush_and_verify_trace(trace_id: str | None) -> dict[str, Any]:
    """Flush async trace logging and perform a single bounded readback via mlflow.get_trace."""
    import mlflow

    if hasattr(mlflow, "flush_trace_async_logging"):
        mlflow.flush_trace_async_logging()

    if not trace_id:
        return {
            "trace_id": "",
            "verified": False,
            "span_count": 0,
            "root_span": "",
            "status": "MISSING_TRACE_ID",
            "error": "mlflow.get_last_active_trace_id() returned None/empty",
        }

    try:
        trace = mlflow.get_trace(trace_id)
        spans = getattr(getattr(trace, "data", None), "spans", None) or []
        info = getattr(trace, "info", None)
        state = getattr(info, "state", "UNKNOWN")
        return {
            "trace_id": trace_id,
            "verified": True,
            "span_count": len(spans),
            "root_span": spans[0].name if spans else "",
            "status": str(state),
        }
    except Exception as exc:
        return {
            "trace_id": trace_id,
            "verified": False,
            "span_count": 0,
            "root_span": "",
            "status": "READBACK_FAILED",
            "error": f"{type(exc).__name__}: {exc}",
        }


def format_trace_url(
    experiment_id: str,
    trace_id: str,
    host: str = "https://diggibyte.databricks.com",
    workspace_id: str = "7474644116043573",
) -> str:
    """Format the Databricks MLflow 3 UI URL for a UC-qualified or legacy trace ID."""
    if not trace_id:
        return ""
    browser_id = trace_id.rsplit("/", 1)[-1] if trace_id.startswith("trace:/") else trace_id
    return f"{host.rstrip('/')}/ml/experiments/{experiment_id}/traces/{browser_id}?o={workspace_id}"
