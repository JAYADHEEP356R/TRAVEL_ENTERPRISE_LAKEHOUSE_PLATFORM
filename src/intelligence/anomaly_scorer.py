"""Task 2: Traced batch inference & volume surge forecasting using UC @prod MLflow 3 models.

Loads:
- models:/<catalog>.ops.travel_volume_forecaster@prod
- models:/<catalog>.ops.travel_anomaly_detector@prod

Writes governed predictions with model & MLflow lineage (model_uri, model_version,
mlflow_run_id, mlflow_trace_id) into:
- <catalog>.ops.anomaly_scores
- <catalog>.ops.volume_forecasts
- <catalog>.ops.model_validation_metrics
"""

from __future__ import annotations

import argparse
import inspect
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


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

from intelligence.features import (
    DETECTOR_FEATURES,
    build_forecast_features,
    engineer_detector_features,
    fit_anomaly_detector,
    fit_volume_forecaster,
    score_row_signals,
    top_signals_text,
)
from intelligence.mlflow_utils import (
    configure_mlflow_experiment,
    flush_and_verify_trace,
    format_trace_url,
)


def score_and_forecast_with_models(
    metrics_df: pd.DataFrame,
    config_df: pd.DataFrame,
    forecaster=None,
    detector=None,
    forecaster_meta: tuple[str, str] = ("local://HuberRegressor", "local"),
    detector_meta: tuple[str, str] = ("local://IsolationForest", "local"),
    mlflow_run_id: str = "local",
    mlflow_trace_id: str = "local",
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Run batch inference using provided (or freshly trained for tests) sklearn models."""
    if forecaster is None:
        forecaster = fit_volume_forecaster(metrics_df)
    eng_df = engineer_detector_features(metrics_df, config_df, forecaster)
    if detector is None:
        detector = fit_anomaly_detector(eng_df)

    cfg_map = config_df.set_index("feed_name").to_dict(orient="index")
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    x_all = eng_df[DETECTOR_FEATURES].astype(float)
    iso_scores = detector.decision_function(x_all)
    iso_preds = detector.predict(x_all)

    score_rows: list[dict[str, Any]] = []
    forecast_rows: list[dict[str, Any]] = []
    val_rows: list[dict[str, Any]] = []

    for i, row in eng_df.iterrows():
        feed_name = str(row["feed_name"])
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
        iso_s = round(float(iso_scores[i]), 4)
        feats = {c: float(row[c]) for c in DETECTOR_FEATURES}
        anomaly_score, risk_level, is_anomaly, pattern, iso_outlier = score_row_signals(
            feats=feats, cfg=cfg, iso_score=iso_s, iso_pred=int(iso_preds[i])
        )
        row_dict = row.to_dict()
        row_dict["iso_outlier_flag"] = iso_outlier
        top_sig = top_signals_text(row_dict)

        pred_vol = float(row["predicted_row_count"])
        half_w = float(row["band_half_width"])
        upper_b = round(pred_vol + half_w, 1)
        lower_b = round(max(0.0, pred_vol - half_w), 1)
        resid_pct = round(((float(row["raw_row_count"]) - pred_vol) / max(pred_vol, 1.0)) * 100.0, 2)
        surge_breach = bool(float(row["raw_row_count"]) > upper_b or float(row["raw_row_count"]) < lower_b)

        contrib = {k: (int(v) if k == "schema_drift_flag" else float(v)) for k, v in feats.items()}
        contrib["isolation_forest_score"] = iso_s

        score_rows.append(
            {
                "batch_date": row["batch_date"],
                "feed_name": feed_name,
                "anomaly_score": anomaly_score,
                "risk_level": risk_level,
                "is_anomaly": is_anomaly,
                "anomaly_pattern": pattern,
                "isolation_forest_score": iso_s,
                "volume_robust_z": float(row["volume_robust_z"]),
                "amount_mean_robust_z": float(row["amount_mean_robust_z"]),
                "null_rate_ratio": float(row["null_rate_ratio"]),
                "duplicate_rate_ratio": float(row["duplicate_rate_ratio"]),
                "freshness_sla_ratio": float(row["freshness_sla_ratio"]),
                "schema_drift_flag": int(row["schema_drift_flag"]),
                "predicted_row_count": pred_vol,
                "volume_residual_pct": resid_pct,
                "surge_band_breach": surge_breach,
                "top_contributing_signals": top_sig,
                "feature_contributions_json": json.dumps(contrib),
                "owner_team": row["owner_team"],
                "detector_model_uri": detector_meta[0],
                "detector_model_version": detector_meta[1],
                "mlflow_run_id": mlflow_run_id,
                "mlflow_trace_id": mlflow_trace_id,
                "scored_at": now_utc,
            }
        )

        forecast_rows.append(
            {
                "batch_date": row["batch_date"],
                "feed_name": feed_name,
                "is_future_forecast": False,
                "actual_row_count": int(row["raw_row_count"]),
                "predicted_row_count": pred_vol,
                "predicted_lower_bound": lower_b,
                "predicted_upper_bound": upper_b,
                "volume_residual_pct": resid_pct,
                "surge_band_breach": surge_breach,
                "predicted_risk_score": anomaly_score,
                "forecaster_model_uri": forecaster_meta[0],
                "forecaster_model_version": forecaster_meta[1],
                "mlflow_run_id": mlflow_run_id,
                "mlflow_trace_id": mlflow_trace_id,
                "scored_at": now_utc,
            }
        )

    synth_faults = pd.DataFrame(
        [
            [7.5, 0.2, 12.0, 0.2, 22.0, 0.0, 0.0],
            [0.8, 5.2, 0.0, 18.0, 18.0, 0.0, 0.3],
            [0.2, 0.1, 0.0, 0.2, 42.0, 1.0, 0.0],
            [0.1, 0.1, 0.0, 0.2, 0.0, 0.0, 3.25],
        ],
        columns=DETECTOR_FEATURES,
    )
    f_scores = detector.decision_function(synth_faults)
    f_preds = detector.predict(synth_faults)

    for feed_name, feed_grp in eng_df.groupby("feed_name"):
        cfg = cfg_map.get(
            feed_name,
            {
                "freshness_sla_minutes": 60,
                "max_null_rate_pct": 2.0,
                "max_duplicate_rate_pct": 2.0,
                "volume_zscore_threshold": 2.5,
                "fare_zscore_threshold": 2.5,
            },
        )
        max_dt = pd.to_datetime(feed_grp["batch_date"]).max()
        next_dt_str = (max_dt + timedelta(days=1)).strftime("%Y-%m-%d")
        next_x = build_forecast_features(pd.DataFrame([{"batch_date": next_dt_str, "feed_name": feed_name}]))
        next_pred = round(max(0.0, float(forecaster.predict(next_x)[0])), 1)
        half_w = float(feed_grp["band_half_width"].iloc[0])
        recent_scores = [s["anomaly_score"] for s in score_rows if s["feed_name"] == feed_name][-3:]

        forecast_rows.append(
            {
                "batch_date": next_dt_str,
                "feed_name": str(feed_name),
                "is_future_forecast": True,
                "actual_row_count": None,
                "predicted_row_count": next_pred,
                "predicted_lower_bound": round(max(0.0, next_pred - half_w), 1),
                "predicted_upper_bound": round(next_pred + half_w, 1),
                "volume_residual_pct": 0.0,
                "surge_band_breach": False,
                "predicted_risk_score": round(float(np.mean(recent_scores)), 2),
                "forecaster_model_uri": forecaster_meta[0],
                "forecaster_model_version": forecaster_meta[1],
                "mlflow_run_id": mlflow_run_id,
                "mlflow_trace_id": mlflow_trace_id,
                "scored_at": now_utc,
            }
        )

        clean_grp = feed_grp[feed_grp["dq_status"] == "PASS"]
        eval_grp = clean_grp if len(clean_grp) >= 3 else feed_grp
        y_true_vol = eval_grp["raw_row_count"].astype(float).to_numpy()
        y_pred_vol = eval_grp["predicted_row_count"].astype(float).to_numpy()
        mae = float(np.mean(np.abs(y_true_vol - y_pred_vol)))
        mape = float(np.mean(np.abs(y_true_vol - y_pred_vol) / np.maximum(y_true_vol, 1.0)) * 100.0)

        x_clean = eval_grp[DETECTOR_FEATURES].astype(float)
        c_scores = detector.decision_function(x_clean)
        c_preds = detector.predict(x_clean)

        fault_flags = [
            score_row_signals(synth_faults.iloc[j].to_dict(), cfg, float(f_scores[j]), int(f_preds[j]))[2]
            for j in range(len(synth_faults))
        ]
        clean_flags = [
            score_row_signals(x_clean.iloc[j].to_dict(), cfg, float(c_scores[j]), int(c_preds[j]))[2]
            for j in range(len(x_clean))
        ]
        tp = sum(1 for x in fault_flags if x)
        fn = sum(1 for x in fault_flags if not x)
        fp = sum(1 for x in clean_flags if x)
        tn = sum(1 for x in clean_flags if not x)

        precision = round(tp / max(tp + fp, 1), 3)
        recall = round(tp / max(tp + fn, 1), 3)
        f1 = round((2 * precision * recall) / max(precision + recall, 1e-9), 3)
        fpr = round(fp / max(fp + tn, 1), 3)

        val_rows.append(
            {
                "feed_name": str(feed_name),
                "detector_model_uri": detector_meta[0],
                "detector_model_version": detector_meta[1],
                "forecaster_model_uri": forecaster_meta[0],
                "forecaster_model_version": forecaster_meta[1],
                "precision_score": precision,
                "recall_score": recall,
                "f1_score": f1,
                "false_positive_rate": fpr,
                "forecast_mae_rows": round(mae, 2),
                "forecast_mape_pct": round(mape, 2),
                "baseline_batches_evaluated": int(len(eval_grp)),
                "fault_probes_evaluated": int(len(synth_faults)),
                "mlflow_run_id": mlflow_run_id,
                "mlflow_trace_id": mlflow_trace_id,
                "evaluated_at": now_utc,
            }
        )

    return pd.DataFrame(score_rows), pd.DataFrame(forecast_rows), pd.DataFrame(val_rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run traced batch scoring using UC @prod MLflow 3 models.")
    parser.add_argument("--catalog", default="jayadheep_r", help="Target Unity Catalog")
    parser.add_argument(
        "--experiment-path",
        default="/Users/jayadheep.r@diggibyte.com/de057_ml/travel_anomaly_mlflow",
        help="MLflow experiment path in Databricks Workspace",
    )
    parser.add_argument("--warehouse-id", default="669a4420d259b98d", help="SQL Warehouse ID for UC tracing")
    args = parser.parse_args()

    import mlflow
    import mlflow.sklearn
    from mlflow.entities import SpanType
    from mlflow.tracking import MlflowClient
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    exp_info = configure_mlflow_experiment(
        experiment_path=args.experiment_path,
        catalog=args.catalog,
        schema="ops",
        warehouse_id=args.warehouse_id,
    )
    client = MlflowClient(registry_uri="databricks-uc")

    forecaster_name = f"{args.catalog}.ops.travel_volume_forecaster"
    detector_name = f"{args.catalog}.ops.travel_anomaly_detector"
    forecaster_uri = f"models:/{forecaster_name}@prod"
    detector_uri = f"models:/{detector_name}@prod"

    @mlflow.trace(name="load_uc_prod_models", span_type=SpanType.RETRIEVER)
    def load_uc_prod_models() -> dict[str, Any]:
        f_ver = str(client.get_model_version_by_alias(forecaster_name, "prod").version)
        d_ver = str(client.get_model_version_by_alias(detector_name, "prod").version)
        forecaster = mlflow.sklearn.load_model(forecaster_uri)
        detector = mlflow.sklearn.load_model(detector_uri)
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_outputs(
                {
                    "forecaster_uri": forecaster_uri,
                    "forecaster_version": f"v{f_ver}",
                    "detector_uri": detector_uri,
                    "detector_version": f"v{d_ver}",
                }
            )
        return {
            "forecaster": forecaster,
            "detector": detector,
            "f_ver": f"v{f_ver}",
            "d_ver": f"v{d_ver}",
        }

    @mlflow.trace(name="fetch_batch_dq_telemetry", span_type=SpanType.RETRIEVER)
    def fetch_batch_dq_telemetry() -> dict[str, Any]:
        metrics_df = spark.table(f"`{args.catalog}`.`ops`.`batch_dq_metrics`").toPandas()
        config_df = spark.table(f"`{args.catalog}`.`ops`.`pipeline_config`").toPandas()
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_outputs(
                {
                    "batches_loaded": int(len(metrics_df)),
                    "feeds_configured": int(len(config_df)),
                    "latest_batch_date": str(metrics_df["batch_date"].max()) if len(metrics_df) else "",
                }
            )
        return {"metrics_df": metrics_df, "config_df": config_df}

    @mlflow.trace(name="run_hybrid_scoring_and_forecast", span_type=SpanType.TOOL)
    def run_scoring_step(
        models: dict[str, Any],
        telemetry: dict[str, Any],
        run_id: str,
    ) -> dict[str, Any]:
        scores_df, forecasts_df, val_df = score_and_forecast_with_models(
            metrics_df=telemetry["metrics_df"],
            config_df=telemetry["config_df"],
            forecaster=models["forecaster"],
            detector=models["detector"],
            forecaster_meta=(forecaster_uri, models["f_ver"]),
            detector_meta=(detector_uri, models["d_ver"]),
            mlflow_run_id=run_id,
            mlflow_trace_id="pending",
        )
        future_rows = forecasts_df[forecasts_df["is_future_forecast"] == True]  # noqa: E712
        summary = {
            "batches_scored": int(len(scores_df)),
            "anomalies_flagged": int(scores_df["is_anomaly"].sum()),
            "surge_band_breaches": int(scores_df["surge_band_breach"].sum()),
            "max_anomaly_score": round(float(scores_df["anomaly_score"].max()), 2) if len(scores_df) else 0.0,
            "per_feed_validation": val_df[
                ["feed_name", "f1_score", "forecast_mae_rows", "forecast_mape_pct"]
            ].to_dict(orient="records"),
            "next_day_forecasts": future_rows[
                ["batch_date", "feed_name", "predicted_row_count", "predicted_lower_bound", "predicted_upper_bound"]
            ].to_dict(orient="records"),
        }
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_outputs(summary)
        return {
            "scores_df": scores_df,
            "forecasts_df": forecasts_df,
            "val_df": val_df,
            "summary": summary,
        }

    @mlflow.trace(name="de057_batch_anomaly_scoring", span_type=SpanType.CHAIN)
    def run_traced_batch_scoring(run_id: str) -> dict[str, Any]:
        models = load_uc_prod_models()
        telemetry = fetch_batch_dq_telemetry()
        scored = run_scoring_step(models, telemetry, run_id)
        return {
            **scored,
            "f_ver": models["f_ver"],
            "d_ver": models["d_ver"],
        }

    with mlflow.start_run(run_name="de057_batch_scoring_and_forecast") as run:
        run_id = run.info.run_id
        mlflow.set_tags(
            {
                "project": "DE-057",
                "stage": "batch_inference",
                "detector_model_uri": detector_uri,
                "forecaster_model_uri": forecaster_uri,
                "mlflow_version": exp_info["mlflow_version"],
            }
        )
        result = run_traced_batch_scoring(run_id)
        scoring_trace_id = mlflow.get_last_active_trace_id() or ""
        if scoring_trace_id:
            mlflow.set_tag("mlflow_trace_id", scoring_trace_id)

        scores_df = result["scores_df"].copy()
        forecasts_df = result["forecasts_df"].copy()
        val_df = result["val_df"].copy()
        for df in (scores_df, forecasts_df, val_df):
            df["mlflow_run_id"] = run_id
            df["mlflow_trace_id"] = scoring_trace_id

        summary = result["summary"]
        mlflow.log_params(
            {
                "detector_uri": detector_uri,
                "detector_version": result["d_ver"],
                "forecaster_uri": forecaster_uri,
                "forecaster_version": result["f_ver"],
                "catalog": args.catalog,
            }
        )
        metrics_to_log: dict[str, float] = {
            "batches_scored": float(summary["batches_scored"]),
            "anomalies_flagged": float(summary["anomalies_flagged"]),
            "surge_band_breaches": float(summary["surge_band_breaches"]),
            "max_anomaly_score": float(summary["max_anomaly_score"]),
        }
        for fv in summary["per_feed_validation"]:
            fname = str(fv["feed_name"])
            metrics_to_log[f"{fname}_forecast_mape_pct"] = float(fv["forecast_mape_pct"])
            metrics_to_log[f"{fname}_f1_score"] = float(fv["f1_score"])
        for nf in summary["next_day_forecasts"]:
            fname = str(nf["feed_name"])
            metrics_to_log[f"{fname}_next_day_predicted_rows"] = float(nf["predicted_row_count"])
        mlflow.log_metrics(metrics_to_log)
        mlflow.log_dict(
            {
                **summary,
                "mlflow_run_id": run_id,
                "mlflow_trace_id": scoring_trace_id,
                "detector_version": result["d_ver"],
                "forecaster_version": result["f_ver"],
            },
            "batch_scoring_summary.json",
        )

    spark.createDataFrame(scores_df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"`{args.catalog}`.`ops`.`anomaly_scores`"
    )
    spark.createDataFrame(forecasts_df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"`{args.catalog}`.`ops`.`volume_forecasts`"
    )
    spark.createDataFrame(val_df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"`{args.catalog}`.`ops`.`model_validation_metrics`"
    )

    trace_check = flush_and_verify_trace(scoring_trace_id)
    trace_url = format_trace_url(exp_info["experiment_id"], scoring_trace_id)

    anomalies = int(scores_df["is_anomaly"].sum())
    print(
        f"[OK] Scored {len(scores_df)} batches ({anomalies} anomalies) using "
        f"{detector_uri} ({result['d_ver']}) & {forecaster_uri} ({result['f_ver']}) | run_id={run_id}"
    )
    print(
        f"[OK] Trace Readback | verified={trace_check['verified']} | "
        f"spans={trace_check['span_count']} | status={trace_check['status']} | "
        f"trace_id={trace_check['trace_id']} | url={trace_url}"
    )
    if not trace_check["verified"]:
        print(f"[WARN] Trace readback error: {trace_check.get('error', 'unknown')}")


if __name__ == "__main__":
    main()
