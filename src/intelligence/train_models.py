"""Task 1: Train, validate, trace, and register MLflow 3 models in Unity Catalog for DE-057.

Registers two governed Unity Catalog models with @prod alias:
1. <catalog>.ops.travel_volume_forecaster  (HuberRegressor for seasonal volume & surge bounds)
2. <catalog>.ops.travel_anomaly_detector   (StandardScaler + IsolationForest for anomaly detection)
"""

from __future__ import annotations

import argparse
import inspect
import sys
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
    FORECAST_FEATURES,
    build_forecast_features,
    engineer_detector_features,
    fit_anomaly_detector,
    fit_volume_forecaster,
    score_row_signals,
)
from intelligence.mlflow_utils import (
    configure_mlflow_experiment,
    flush_and_verify_trace,
    format_trace_url,
)


def _latest_version(client, full_name: str, model_info) -> str:
    if getattr(model_info, "registered_model_version", None):
        return str(model_info.registered_model_version)
    versions = client.search_model_versions(f"name='{full_name}'")
    return str(max(int(v.version) for v in versions))


def main() -> None:
    parser = argparse.ArgumentParser(description="Train and register DE-057 MLflow 3 models in Unity Catalog.")
    parser.add_argument("--catalog", default="jayadheep_r", help="Target Unity Catalog")
    parser.add_argument(
        "--experiment-path",
        default="/Users/jayadheep.r@diggibyte.com/de057_ml/travel_anomaly_mlflow",
        help="MLflow experiment path in Databricks Workspace",
    )
    parser.add_argument("--warehouse-id", default="669a4420d259b98d", help="SQL Warehouse ID for UC tracing")
    args = parser.parse_args()

    import mlflow
    import mlflow.data
    import mlflow.sklearn
    from mlflow.entities import SpanType
    from mlflow.models import infer_signature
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

    @mlflow.trace(name="load_training_telemetry", span_type=SpanType.RETRIEVER)
    def load_training_telemetry() -> dict[str, Any]:
        metrics_df = spark.table(f"`{args.catalog}`.`ops`.`batch_dq_metrics`").toPandas()
        config_df = spark.table(f"`{args.catalog}`.`ops`.`pipeline_config`").toPandas()
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_outputs(
                {
                    "batch_dq_metrics_rows": int(len(metrics_df)),
                    "pipeline_config_rows": int(len(config_df)),
                    "feeds": sorted(config_df["feed_name"].astype(str).unique().tolist()),
                }
            )
        return {"metrics_df": metrics_df, "config_df": config_df}

    @mlflow.trace(name="train_volume_forecaster", span_type=SpanType.TOOL)
    def train_volume_forecaster_step(metrics_df: pd.DataFrame) -> dict[str, Any]:
        clean_metrics = metrics_df[metrics_df["dq_status"] == "PASS"]
        train_vol_df = clean_metrics if len(clean_metrics) >= 4 else metrics_df
        x_vol = build_forecast_features(train_vol_df)
        y_vol = train_vol_df["raw_row_count"].astype(float).to_numpy()

        forecaster = fit_volume_forecaster(metrics_df)
        vol_preds = forecaster.predict(x_vol)
        vol_mae = float(np.mean(np.abs(y_vol - vol_preds)))
        vol_mape = float(np.mean(np.abs(y_vol - vol_preds) / np.maximum(y_vol, 1.0)) * 100.0)

        per_feed_metrics: dict[str, float] = {}
        for feed_name, grp in train_vol_df.groupby("feed_name"):
            fx = build_forecast_features(grp)
            fy = grp["raw_row_count"].astype(float).to_numpy()
            fp = forecaster.predict(fx)
            f_mae = float(np.mean(np.abs(fy - fp)))
            f_mape = float(np.mean(np.abs(fy - fp) / np.maximum(fy, 1.0)) * 100.0)
            per_feed_metrics[f"{feed_name}_mae_rows"] = round(f_mae, 3)
            per_feed_metrics[f"{feed_name}_mape_pct"] = round(f_mape, 3)

        with mlflow.start_run(run_name="train_travel_volume_forecaster", nested=True) as f_run:
            mlflow.log_params(
                {
                    "algorithm": "HuberRegressor",
                    "max_iter": 300,
                    "features": ",".join(FORECAST_FEATURES),
                    "training_batches": int(len(train_vol_df)),
                    "catalog": args.catalog,
                }
            )
            log_metrics_payload = {
                "train_mae_rows": round(vol_mae, 3),
                "train_mape_pct": round(vol_mape, 3),
                **per_feed_metrics,
            }
            mlflow.log_metrics(log_metrics_payload)
            mlflow.log_input(
                mlflow.data.from_pandas(
                    train_vol_df,
                    source=f"{args.catalog}.ops.batch_dq_metrics",
                    name="batch_dq_metrics_baseline",
                ),
                context="training",
            )
            mlflow.log_dict(
                {
                    "model_name": forecaster_name,
                    "features": FORECAST_FEATURES,
                    "coefficients": [round(float(c), 6) for c in forecaster.coef_],
                    "intercept": round(float(forecaster.intercept_), 6),
                    "metrics": log_metrics_payload,
                },
                "forecaster_summary.json",
            )
            f_sig = infer_signature(x_vol, vol_preds)
            f_info = mlflow.sklearn.log_model(
                sk_model=forecaster,
                name="travel_volume_forecaster",
                signature=f_sig,
                input_example=x_vol.head(3),
                registered_model_name=forecaster_name,
            )
            f_version = _latest_version(client, forecaster_name, f_info)
            client.set_registered_model_alias(forecaster_name, "prod", f_version)
            client.update_registered_model(
                name=forecaster_name,
                description="DE-057 HuberRegressor seasonal volume & surge-bound forecaster per travel feed.",
            )
            client.update_model_version(
                name=forecaster_name,
                version=f_version,
                description=f"Trained on {len(train_vol_df)} clean batches; MAPE={vol_mape:.2f}%, MAE={vol_mae:.2f} rows.",
            )
            return {
                "forecaster": forecaster,
                "version": f_version,
                "run_id": f_run.info.run_id,
                "mae": round(vol_mae, 3),
                "mape": round(vol_mape, 3),
            }

    @mlflow.trace(name="train_and_validate_anomaly_detector", span_type=SpanType.TOOL)
    def train_anomaly_detector_step(
        metrics_df: pd.DataFrame,
        config_df: pd.DataFrame,
        forecaster,
    ) -> dict[str, Any]:
        cfg_map = config_df.set_index("feed_name").to_dict(orient="index")
        eng_df = engineer_detector_features(metrics_df, config_df, forecaster)
        detector = fit_anomaly_detector(eng_df)

        clean_eng = eng_df[eng_df["dq_status"] == "PASS"]
        x_det = (clean_eng if len(clean_eng) >= 4 else eng_df)[DETECTOR_FEATURES].astype(float)
        det_preds = detector.predict(x_det)

        probe_profiles = [
            "volume_and_null_spike",
            "distribution_and_duplicates",
            "schema_drift",
            "freshness_breach",
        ]
        synth_faults = pd.DataFrame(
            [
                [7.5, 0.2, 12.0, 0.2, 22.0, 0.0, 0.0],
                [0.8, 5.2, 0.0, 18.0, 18.0, 0.0, 0.3],
                [0.2, 0.1, 0.0, 0.2, 42.0, 1.0, 0.0],
                [0.1, 0.1, 0.0, 0.2, 0.0, 0.0, 3.25],
            ],
            columns=DETECTOR_FEATURES,
        )
        default_cfg = next(iter(cfg_map.values()))
        f_scores = detector.decision_function(synth_faults)
        f_preds = detector.predict(synth_faults)
        c_scores = detector.decision_function(x_det)
        c_preds = detector.predict(x_det)

        fault_flags = [
            score_row_signals(synth_faults.iloc[j].to_dict(), default_cfg, float(f_scores[j]), int(f_preds[j]))[2]
            for j in range(len(synth_faults))
        ]
        clean_flags = [
            score_row_signals(x_det.iloc[j].to_dict(), default_cfg, float(c_scores[j]), int(c_preds[j]))[2]
            for j in range(len(x_det))
        ]
        tp = sum(1 for x in fault_flags if x)
        fn = sum(1 for x in fault_flags if not x)
        fp = sum(1 for x in clean_flags if x)
        tn = sum(1 for x in clean_flags if not x)
        precision = round(tp / max(tp + fp, 1), 3)
        recall = round(tp / max(tp + fn, 1), 3)
        f1 = round((2 * precision * recall) / max(precision + recall, 1e-9), 3)
        fpr = round(fp / max(fp + tn, 1), 3)

        with mlflow.start_run(run_name="train_travel_anomaly_detector", nested=True) as d_run:
            mlflow.log_params(
                {
                    "algorithm": "Pipeline(StandardScaler+IsolationForest)",
                    "n_estimators": 100,
                    "contamination": 0.05,
                    "features": ",".join(DETECTOR_FEATURES),
                    "training_batches": int(len(x_det)),
                    "catalog": args.catalog,
                }
            )
            mlflow.log_metrics(
                {
                    "val_precision": precision,
                    "val_recall": recall,
                    "val_f1": f1,
                    "val_false_positive_rate": fpr,
                    "val_tp": tp,
                    "val_fp": fp,
                    "val_tn": tn,
                    "val_fn": fn,
                }
            )
            mlflow.log_input(
                mlflow.data.from_pandas(
                    x_det,
                    source=f"{args.catalog}.ops.batch_dq_metrics",
                    name="engineered_7feature_baseline",
                ),
                context="training",
            )
            mlflow.log_dict(
                {
                    "model_name": detector_name,
                    "features": DETECTOR_FEATURES,
                    "confusion_matrix": {"tp": tp, "fp": fp, "tn": tn, "fn": fn},
                    "metrics": {
                        "precision": precision,
                        "recall": recall,
                        "f1": f1,
                        "false_positive_rate": fpr,
                    },
                    "fault_probes": [
                        {"profile": probe_profiles[j], "detected": bool(fault_flags[j])}
                        for j in range(len(probe_profiles))
                    ],
                },
                "detector_validation_summary.json",
            )
            d_sig = infer_signature(x_det, det_preds)
            d_info = mlflow.sklearn.log_model(
                sk_model=detector,
                name="travel_anomaly_detector",
                signature=d_sig,
                input_example=x_det.head(3),
                registered_model_name=detector_name,
            )
            d_version = _latest_version(client, detector_name, d_info)
            client.set_registered_model_alias(detector_name, "prod", d_version)
            client.update_registered_model(
                name=detector_name,
                description="DE-057 StandardScaler + IsolationForest 7-feature anomaly detector for travel batch telemetry.",
            )
            client.update_model_version(
                name=detector_name,
                version=d_version,
                description=f"Trained on {len(x_det)} clean batches; Precision={precision:.3f}, Recall={recall:.3f}, F1={f1:.3f}.",
            )
            return {
                "version": d_version,
                "run_id": d_run.info.run_id,
                "precision": precision,
                "recall": recall,
                "f1": f1,
                "fpr": fpr,
            }

    @mlflow.trace(name="de057_train_and_register_models", span_type=SpanType.CHAIN)
    def run_training_pipeline() -> dict[str, Any]:
        loaded = load_training_telemetry()
        f_res = train_volume_forecaster_step(loaded["metrics_df"])
        d_res = train_anomaly_detector_step(loaded["metrics_df"], loaded["config_df"], f_res["forecaster"])
        return {
            "forecaster_version": f_res["version"],
            "forecaster_run_id": f_res["run_id"],
            "forecaster_mape_pct": f_res["mape"],
            "forecaster_mae_rows": f_res["mae"],
            "detector_version": d_res["version"],
            "detector_run_id": d_res["run_id"],
            "detector_f1": d_res["f1"],
            "detector_precision": d_res["precision"],
            "detector_recall": d_res["recall"],
        }

    with mlflow.start_run(run_name="de057_training_pipeline") as parent_run:
        mlflow.set_tags(
            {
                "project": "DE-057",
                "stage": "training",
                "mlflow_version": exp_info["mlflow_version"],
                "uc_trace_schema": f"{args.catalog}.ops",
            }
        )
        summary = run_training_pipeline()
        train_trace_id = mlflow.get_last_active_trace_id()
        if train_trace_id:
            mlflow.set_tag("mlflow_trace_id", train_trace_id)
        mlflow.log_metrics(
            {
                "forecaster_mape_pct": summary["forecaster_mape_pct"],
                "detector_val_f1": summary["detector_f1"],
            }
        )

    trace_check = flush_and_verify_trace(train_trace_id)
    trace_url = format_trace_url(exp_info["experiment_id"], train_trace_id or "")

    print(
        f"[OK] MLflow={exp_info['mlflow_version']} | exp_id={exp_info['experiment_id']} | "
        f"trace_loc={exp_info['trace_location']} | parent_run={parent_run.info.run_id}"
    )
    print(
        f"[OK] UC @prod Models | {forecaster_name}@prod=v{summary['forecaster_version']} "
        f"(run={summary['forecaster_run_id']}, MAPE={summary['forecaster_mape_pct']:.2f}%) | "
        f"{detector_name}@prod=v{summary['detector_version']} "
        f"(run={summary['detector_run_id']}, F1={summary['detector_f1']:.3f})"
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
