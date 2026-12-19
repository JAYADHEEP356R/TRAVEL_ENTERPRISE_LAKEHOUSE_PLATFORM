"""Task 3: Traced AI Incident Triage using Databricks Foundation Models (ai_query).

Calls system.ai.claude-haiku-5-5 ONLY on anomalous or DQ-failed batches (budget-safe),
traces LLM prompts/responses in MLflow 3 Unity Catalog trace tables, and merges
incidents idempotently into <catalog>.ops.triage_incidents.
Also ensures <catalog>.ops.triage_actions_audit exists for safe human-in-the-loop approvals.
"""

from __future__ import annotations

import argparse
import inspect
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType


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

from intelligence.mlflow_utils import (
    configure_mlflow_experiment,
    flush_and_verify_trace,
    format_trace_url,
)


INCIDENTS_SCHEMA = StructType(
    [
        StructField("incident_id", StringType(), False),
        StructField("batch_date", StringType(), False),
        StructField("feed_name", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("anomaly_score", DoubleType(), False),
        StructField("anomaly_pattern", StringType(), False),
        StructField("owner_team", StringType(), False),
        StructField("quarantined_row_count", LongType(), False),
        StructField("quarantined_amount_usd", DoubleType(), False),
        StructField("downstream_gold_tables", StringType(), False),
        StructField("top_contributing_signals", StringType(), False),
        StructField("root_cause_category", StringType(), False),
        StructField("ai_evidence_summary", StringType(), False),
        StructField("recommended_next_action", StringType(), False),
        StructField("incident_status", StringType(), False),
        StructField("ai_model_used", StringType(), False),
        StructField("mlflow_run_id", StringType(), False),
        StructField("mlflow_trace_id", StringType(), False),
        StructField("created_at", StringType(), False),
    ]
)


def _ensure_tables(spark: SparkSession, catalog: str) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.`ops`.`triage_incidents` (
            incident_id STRING NOT NULL,
            batch_date STRING NOT NULL,
            feed_name STRING NOT NULL,
            severity STRING NOT NULL,
            anomaly_score DOUBLE NOT NULL,
            anomaly_pattern STRING NOT NULL,
            owner_team STRING NOT NULL,
            quarantined_row_count BIGINT NOT NULL,
            quarantined_amount_usd DOUBLE NOT NULL,
            downstream_gold_tables STRING NOT NULL,
            top_contributing_signals STRING NOT NULL,
            root_cause_category STRING NOT NULL,
            ai_evidence_summary STRING NOT NULL,
            recommended_next_action STRING NOT NULL,
            incident_status STRING NOT NULL,
            ai_model_used STRING NOT NULL,
            mlflow_run_id STRING NOT NULL,
            mlflow_trace_id STRING NOT NULL,
            created_at STRING NOT NULL
        ) USING DELTA
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.`ops`.`triage_actions_audit` (
            action_id STRING NOT NULL,
            incident_id STRING NOT NULL,
            batch_date STRING NOT NULL,
            feed_name STRING NOT NULL,
            action_type STRING NOT NULL,
            execution_mode STRING NOT NULL,
            actor_email STRING NOT NULL,
            justification STRING NOT NULL,
            affected_records BIGINT NOT NULL,
            action_status STRING NOT NULL,
            created_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def _fallback_classification(pattern: str) -> tuple[str, str]:
    mapping = {
        "VOLUME_AND_NULL_SPIKE": (
            "SOURCE_DATA_DEFECT",
            "Inspect partner API payload changes, isolate null customer_id records in Quarantine, and notify partner engineering before replaying.",
        ),
        "COMPLETENESS_NULL_SPIKE": (
            "SOURCE_DATA_DEFECT",
            "Verify upstream required field mapping and request corrected partner batch before approving quarantine replay.",
        ),
        "DISTRIBUTION_AND_DUPLICATES": (
            "SOURCE_DATA_DEFECT",
            "Place downstream settlement publish on HOLD, verify Silver Auto CDC deduplication, and request corrected financial export from partner.",
        ),
        "SCHEMA_DRIFT": (
            "SCHEMA_DRIFT",
            "Inspect _rescued_data fields in ops.quarantine_records, approve schema mapping update, and run dry-run validation before backfill.",
        ),
        "FRESHNESS_SLA_BREACH": (
            "FRESHNESS_DELAY",
            "Check partner SFTP delivery logs to confirm transient transfer lag vs missing cutoff, and notify finance consumers.",
        ),
    }
    return mapping.get(
        pattern,
        (
            "TRANSIENT_TECH_OR_MIXED",
            "Inspect batch DQ metrics and sample quarantined rows in the Triage App before approving downstream release.",
        ),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate traced AI triage incidents for flagged anomalous batches.")
    parser.add_argument("--catalog", default="jayadheep_r", help="Target Unity Catalog")
    parser.add_argument(
        "--experiment-path",
        default="/Users/jayadheep.r@diggibyte.com/de057_ml/travel_anomaly_mlflow",
        help="MLflow experiment path in Databricks Workspace",
    )
    parser.add_argument("--warehouse-id", default="669a4420d259b98d", help="SQL Warehouse ID for UC tracing")
    parser.add_argument("--model", default="system.ai.claude-haiku-5-5", help="Databricks AI model endpoint")
    args = parser.parse_args()

    import mlflow
    from mlflow.entities import SpanType

    spark = SparkSession.builder.getOrCreate()
    _ensure_tables(spark, args.catalog)
    exp_info = configure_mlflow_experiment(
        experiment_path=args.experiment_path,
        catalog=args.catalog,
        schema="ops",
        warehouse_id=args.warehouse_id,
    )

    @mlflow.trace(name="retrieve_flagged_batches", span_type=SpanType.RETRIEVER)
    def retrieve_flagged_batches() -> dict[str, Any]:
        scores_df = spark.table(f"`{args.catalog}`.`ops`.`anomaly_scores`")
        dq_df = spark.table(f"`{args.catalog}`.`ops`.`batch_dq_metrics`")
        quar_df = spark.table(f"`{args.catalog}`.`ops`.`quarantine_records`")
        existing_df = spark.table(f"`{args.catalog}`.`ops`.`triage_incidents`").select("incident_id", "incident_status")

        flagged = (
            scores_df.join(
                dq_df.select(
                    "batch_date",
                    "feed_name",
                    "dq_status",
                    "quarantined_row_count",
                    "quarantined_amount_usd",
                    "null_rate_pct",
                    "duplicate_rate_pct",
                    "rescued_schema_drift_count",
                    "max_freshness_lag_min",
                    "downstream_gold_tables",
                ),
                on=["batch_date", "feed_name"],
                how="inner",
            )
            .filter((F.col("is_anomaly") == True) | (F.col("dq_status").isin("WARN", "FAIL")))  # noqa: E712
            .collect()
        )
        existing_ids = {row["incident_id"]: row["incident_status"] for row in existing_df.collect()}
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_outputs(
                {
                    "flagged_count": len(flagged),
                    "flagged_batches": [f"{r['batch_date']}/{r['feed_name']}" for r in flagged],
                }
            )
        return {"flagged": flagged, "quar_df": quar_df, "existing_ids": existing_ids}

    @mlflow.trace(name="llm_triage_incident", span_type=SpanType.LLM)
    def call_ai_triage(
        model_name: str,
        evidence_payload: dict[str, Any],
        fallback_pattern: str,
    ) -> tuple[str, str, str, str]:
        prompt = (
            "You are a Senior Travel Data Reliability Engineer. Analyze this batch anomaly evidence JSON "
            "and return ONLY valid compact JSON with keys: "
            "root_cause_category (one of SOURCE_DATA_DEFECT, SCHEMA_DRIFT, FRESHNESS_DELAY, DOWNSTREAM_DEPENDENCY, TRANSIENT_TECH), "
            "ai_evidence_summary (2 concise sentences citing exact metrics and partner/rule evidence), "
            "recommended_next_action (1 safe, concrete remediation step requiring human approval). "
            f"Evidence: {json.dumps(evidence_payload)}"
        )
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_attributes(
                {
                    "model_name": model_name,
                    "feed_name": str(evidence_payload["feed_name"]),
                    "batch_date": str(evidence_payload["batch_date"]),
                }
            )
            span.set_inputs({"model": model_name, "evidence": evidence_payload, "prompt": prompt})

        escaped_prompt = prompt.replace("'", "''")
        try:
            res = spark.sql(f"SELECT ai_query('{model_name}', '{escaped_prompt}') AS resp").collect()[0]["resp"]
            cleaned = str(res).strip()
            if cleaned.startswith("```"):
                cleaned = cleaned.strip("`").replace("json\n", "", 1).strip()
            parsed = json.loads(cleaned)
            out = (
                str(parsed.get("root_cause_category", "SOURCE_DATA_DEFECT")),
                str(parsed.get("ai_evidence_summary", cleaned[:400])),
                str(parsed.get("recommended_next_action", "Inspect evidence in Triage App before replay.")),
                model_name,
            )
            if span is not None:
                span.set_attribute("fallback_used", False)
                span.set_outputs(
                    {
                        "root_cause_category": out[0],
                        "ai_evidence_summary": out[1],
                        "recommended_next_action": out[2],
                        "model_used": out[3],
                    }
                )
            return out
        except Exception as exc:
            fb_cat, fb_act = _fallback_classification(fallback_pattern)
            summary = (
                f"Automated triage detected {fallback_pattern} on {evidence_payload['feed_name']} "
                f"({evidence_payload['batch_date']}) with risk score {evidence_payload['anomaly_score']} "
                f"({evidence_payload['top_contributing_signals']}). Quarantined: "
                f"{evidence_payload['quarantined_row_count']} rows (${evidence_payload['quarantined_amount_usd']:.2f} at risk). "
                f"[Fallback note: {str(exc)[:120]}]"
            )
            if span is not None:
                span.set_attribute("fallback_used", True)
                span.set_outputs(
                    {
                        "root_cause_category": fb_cat,
                        "ai_evidence_summary": summary,
                        "recommended_next_action": fb_act,
                        "model_used": f"{model_name} (fallback)",
                    }
                )
            return fb_cat, summary, fb_act, f"{model_name} (fallback)"

    @mlflow.trace(name="de057_ai_triage_workflow", span_type=SpanType.CHAIN)
    def run_triage_workflow() -> dict[str, Any]:
        loaded = retrieve_flagged_batches()
        flagged = loaded["flagged"]
        quar_df = loaded["quar_df"]
        existing_ids = loaded["existing_ids"]

        if not flagged:
            out = {
                "flagged_batches": 0,
                "ai_calls_made": 0,
                "incidents_merged": 0,
                "estimated_ai_cost_usd": 0.0,
                "new_rows": [],
            }
            span = mlflow.get_current_active_span()
            if span is not None:
                span.set_outputs(out)
            return out

        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        new_rows = []
        ai_calls_made = 0

        for r in flagged:
            incident_id = f"INC-{r['batch_date'].replace('-', '')}-{r['feed_name'].upper()}"
            if incident_id in existing_ids and existing_ids[incident_id] in ("RESOLVED", "APPROVED_SAFE_ACTION"):
                continue

            sample_quar = (
                quar_df.filter((F.col("batch_date") == r["batch_date"]) & (F.col("feed_name") == r["feed_name"]))
                .groupBy("partner_code", "primary_rule_failed")
                .agg(F.count("*").alias("cnt"), F.round(F.sum("amount_usd_at_risk"), 2).alias("usd_risk"))
                .orderBy(F.desc("cnt"))
                .limit(5)
                .collect()
            )
            sample_summary = [
                {
                    "partner_code": sq["partner_code"],
                    "rule": sq["primary_rule_failed"],
                    "count": int(sq["cnt"]),
                    "usd_risk": float(sq["usd_risk"] or 0.0),
                }
                for sq in sample_quar
            ]

            evidence = {
                "batch_date": r["batch_date"],
                "feed_name": r["feed_name"],
                "anomaly_score": float(r["anomaly_score"]),
                "risk_level": r["risk_level"],
                "anomaly_pattern": r["anomaly_pattern"],
                "top_contributing_signals": r["top_contributing_signals"],
                "dq_status": r["dq_status"],
                "quarantined_row_count": int(r["quarantined_row_count"]),
                "quarantined_amount_usd": float(r["quarantined_amount_usd"]),
                "null_rate_pct": float(r["null_rate_pct"]),
                "duplicate_rate_pct": float(r["duplicate_rate_pct"]),
                "rescued_schema_drift_count": int(r["rescued_schema_drift_count"]),
                "max_freshness_lag_min": float(r["max_freshness_lag_min"]),
                "top_quarantine_breakdown": sample_summary,
            }

            ai_calls_made += 1
            cat, summary, action, used_model = call_ai_triage(
                model_name=args.model,
                evidence_payload=evidence,
                fallback_pattern=r["anomaly_pattern"],
            )

            new_rows.append(
                [
                    incident_id,
                    str(r["batch_date"]),
                    str(r["feed_name"]),
                    str(r["risk_level"]),
                    float(r["anomaly_score"]),
                    str(r["anomaly_pattern"]),
                    str(r["owner_team"]),
                    int(r["quarantined_row_count"]),
                    float(r["quarantined_amount_usd"]),
                    str(r["downstream_gold_tables"]),
                    str(r["top_contributing_signals"]),
                    cat,
                    summary,
                    action,
                    existing_ids.get(incident_id, "OPEN"),
                    used_model,
                    "pending",
                    "pending",
                    now_utc,
                ]
            )

        out = {
            "flagged_batches": len(flagged),
            "ai_calls_made": ai_calls_made,
            "incidents_merged": len(new_rows),
            "estimated_ai_cost_usd": round(ai_calls_made * 0.002, 4),
            "new_rows": new_rows,
        }
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_outputs({k: v for k, v in out.items() if k != "new_rows"})
        return out

    with mlflow.start_run(run_name="de057_ai_incident_triage") as run:
        run_id = run.info.run_id
        mlflow.set_tags(
            {
                "project": "DE-057",
                "stage": "ai_triage",
                "llm_model": args.model,
                "mlflow_version": exp_info["mlflow_version"],
            }
        )
        triage_res = run_triage_workflow()
        triage_trace_id = mlflow.get_last_active_trace_id() or ""
        if triage_trace_id:
            mlflow.set_tag("mlflow_trace_id", triage_trace_id)

        mlflow.log_params({"model": args.model, "catalog": args.catalog})
        mlflow.log_metrics(
            {
                "flagged_batches": float(triage_res["flagged_batches"]),
                "ai_calls_made": float(triage_res["ai_calls_made"]),
                "incidents_merged": float(triage_res["incidents_merged"]),
                "estimated_ai_cost_usd": float(triage_res["estimated_ai_cost_usd"]),
            }
        )
        mlflow.log_dict(
            {
                "flagged_batches": triage_res["flagged_batches"],
                "ai_calls_made": triage_res["ai_calls_made"],
                "incidents_merged": triage_res["incidents_merged"],
                "estimated_ai_cost_usd": triage_res["estimated_ai_cost_usd"],
                "mlflow_run_id": run_id,
                "mlflow_trace_id": triage_trace_id,
                "model": args.model,
            },
            "ai_triage_summary.json",
        )

    new_rows = triage_res["new_rows"]
    if new_rows:
        stamped_rows = []
        for row in new_rows:
            row[16] = run_id
            row[17] = triage_trace_id
            stamped_rows.append(tuple(row))
        staged = spark.createDataFrame(stamped_rows, schema=INCIDENTS_SCHEMA)
        staged.createOrReplaceTempView("staged_incidents")
        spark.sql(
            f"""
            MERGE INTO `{args.catalog}`.`ops`.`triage_incidents` AS tgt
            USING staged_incidents AS src
            ON tgt.incident_id = src.incident_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        print(f"[OK] Triaged and merged {len(stamped_rows)} incidents using {args.model} | run_id={run_id}")
    else:
        print(f"[OK] 0 anomalous or DQ-failed batches detected — 0 AI model calls made ($0.00 spend) | run_id={run_id}")

    trace_check = flush_and_verify_trace(triage_trace_id)
    trace_url = format_trace_url(exp_info["experiment_id"], triage_trace_id)
    print(
        f"[OK] Trace Readback | verified={trace_check['verified']} | "
        f"spans={trace_check['span_count']} | status={trace_check['status']} | "
        f"trace_id={trace_check['trace_id']} | url={trace_url}"
    )
    if not trace_check["verified"]:
        print(f"[WARN] Trace readback error: {trace_check.get('error', 'unknown')}")


if __name__ == "__main__":
    main()
