"""Build a validated Genie Agent serialized_space v2 JSON config for DE-057."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any


def _det_id(seed_key: str) -> str:
    return uuid.uuid5(uuid.NAMESPACE_DNS, f"de057-genie-{seed_key}").hex


def build_genie_space_payload(catalog: str = "jayadheep_r") -> dict[str, Any]:
    tables: list[dict[str, Any]] = [
        {
            "identifier": f"{catalog}.gold.booking_traceability",
            "description": [
                "One-row-per-booking lineage linking Bronze source file & SHA-256 record hash through Silver to Gold financial reconciliation."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "booking_id", "description": ["Unique booking identifier (natural key, e.g. BKG-20261204-000001)."]},
                    {"column_name": "batch_date", "description": ["Batch date (YYYY-MM-DD)."], "enable_format_assistance": True},
                    {"column_name": "partner_code", "description": ["Partner code."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "partner_name", "description": ["Travel partner display name."], "synonyms": ["airline", "hotel", "vendor", "partner"], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "category", "description": ["Partner category (AIRLINE, HOTEL, CAR, CRUISE)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "channel", "description": ["Booking channel (MOBILE, WEB, AGENCY, CORPORATE)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "product_type", "description": ["Travel product (FLIGHT, HOTEL, PACKAGE, CAR)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "booking_status", "description": ["Booking lifecycle status (CONFIRMED, MODIFIED, CANCELLED)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "reconciliation_status", "description": ["Settlement reconciliation outcome (MATCHED, UNSETTLED_TIMING_LAG, VARIANCE_ALERT, CANCELLED_NO_SETTLEMENT)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "booking_gross_usd", "description": ["Booking fare + tax in USD."]},
                    {"column_name": "gross_amount_usd", "description": ["Settled gross amount reported by partner in USD."]},
                    {"column_name": "fare_variance_usd", "description": ["Difference between booking_gross_usd and settled gross_amount_usd."]},
                    {"column_name": "_is_late_arrival", "description": ["True if event arrived in a later batch than event_ts."]},
                    {"column_name": "booking_source_file", "description": ["Raw landing volume file path for the booking event."]},
                    {"column_name": "booking_record_hash", "description": ["SHA-256 hash of raw Bronze booking payload for auditability."]},
                    {"column_name": "_gold_updated_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.gold.daily_travel_bookings",
            "description": [
                "Daily Travel bookings, gross fare, tax, booking value, and cancellation rate aggregated by partner, channel, and product type."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "batch_date", "description": ["Batch date (YYYY-MM-DD)."], "enable_format_assistance": True},
                    {"column_name": "partner_code", "description": ["Partner code."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "partner_name", "description": ["Partner name."], "synonyms": ["airline", "hotel", "carrier", "vendor"], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "category", "description": ["Partner category (AIRLINE, HOTEL, CAR, CRUISE)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "partner_tier", "description": ["Partner tier (TIER_1, TIER_2)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "channel", "description": ["Sales channel (MOBILE, WEB, AGENCY, CORPORATE)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "product_type", "description": ["Product type (FLIGHT, HOTEL, PACKAGE, CAR)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "total_bookings", "description": ["Total deduplicated bookings."], "synonyms": ["bookings", "booking volume"]},
                    {"column_name": "confirmed_bookings", "description": ["Count of CONFIRMED bookings."]},
                    {"column_name": "cancelled_bookings", "description": ["Count of CANCELLED bookings."]},
                    {"column_name": "late_arrival_bookings", "description": ["Bookings arriving >= 1 day late."]},
                    {"column_name": "gross_fare_usd", "description": ["Sum of fare_usd before tax."]},
                    {"column_name": "total_booking_value_usd", "description": ["Total booking revenue (fare + tax) in USD."], "synonyms": ["revenue", "booking revenue", "total sales"]},
                    {"column_name": "avg_fare_usd", "description": ["Average fare in USD."]},
                    {"column_name": "cancellation_rate_pct", "description": ["Percentage of cancelled bookings."]},
                    {"column_name": "_gold_updated_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.gold.data_trust_status",
            "description": [
                "Business-facing dataset trust badge (TRUSTED, DEGRADED, HOLD) per batch_date and feed_name with trust_reason and quarantined impact."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "batch_date", "description": ["Batch date (YYYY-MM-DD)."], "enable_format_assistance": True},
                    {"column_name": "feed_name", "description": ["Source feed (booking_events or partner_settlements)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "trust_status", "description": ["Dataset reliability badge: TRUSTED, DEGRADED, or HOLD."], "synonyms": ["data health", "trust badge", "reliability"], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "trust_reason", "description": ["Plain-English explanation for trust_status."]},
                    {"column_name": "dq_status", "description": ["DQ status (PASS, WARN, FAIL)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "dq_pass_rate_pct", "description": ["Percent of raw records passing all DQ rules."]},
                    {"column_name": "quarantined_row_count", "description": ["Rows rejected into quarantine."]},
                    {"column_name": "quarantined_amount_usd", "description": ["Dollar exposure of quarantined rows in USD."], "synonyms": ["revenue at risk", "exposure"]},
                    {"column_name": "max_freshness_lag_min", "description": ["Maximum batch lag in minutes."]},
                    {"column_name": "owner_team", "description": ["Responsible engineering/ops team for triage."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "_computed_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.gold.partner_reconciliation",
            "description": [
                "Daily partner financial reconciliation comparing expected non-cancelled bookings against partner settlements and quarantined revenue at risk."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "batch_date", "description": ["Batch date (YYYY-MM-DD)."], "enable_format_assistance": True},
                    {"column_name": "partner_code", "description": ["Partner code."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "partner_name", "description": ["Partner name."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "category", "description": ["Partner category."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "expected_settle_bookings", "description": ["Non-cancelled Silver bookings expected to settle."]},
                    {"column_name": "settled_bookings", "description": ["Bookings matched with a valid Silver settlement."]},
                    {"column_name": "unmatched_bookings", "description": ["Unsettled bookings due to timing lag or failure."]},
                    {"column_name": "settlement_match_rate_pct", "description": ["Percent of expected bookings settled."]},
                    {"column_name": "expected_gross_usd", "description": ["Expected gross USD from bookings."]},
                    {"column_name": "settled_gross_usd", "description": ["Settled gross USD from partner files."]},
                    {"column_name": "settled_net_payable_usd", "description": ["Net payable USD after partner commission."]},
                    {"column_name": "gross_variance_usd", "description": ["Expected gross minus settled gross USD."]},
                    {"column_name": "quarantined_records", "description": ["Count of quarantined rows for this partner and date."]},
                    {"column_name": "revenue_at_risk_usd", "description": ["USD value of quarantined rows for this partner."], "synonyms": ["quarantined exposure", "at risk revenue"]},
                    {"column_name": "_gold_updated_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.ops.anomaly_scores",
            "description": [
                "Explainable DS anomaly risk scores (0-100) from Rolling Robust Z-Score (MAD) + Isolation Forest + HuberRegressor seasonal volume residuals."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "batch_date", "description": ["Batch date (YYYY-MM-DD)."], "enable_format_assistance": True},
                    {"column_name": "feed_name", "description": ["Source feed name."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "anomaly_score", "description": ["Composite operational risk score (0 to 100)."], "synonyms": ["risk score"]},
                    {"column_name": "risk_level", "description": ["Risk tier: LOW, MEDIUM, HIGH, or CRITICAL."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "is_anomaly", "description": ["True when batch is flagged anomalous."]},
                    {"column_name": "anomaly_pattern", "description": ["Classified anomaly pattern."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "top_contributing_signals", "description": ["Human-readable breakdown of top features driving the score."]},
                    {"column_name": "owner_team", "description": ["Responsible team for routing."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "scored_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.ops.batch_dq_metrics",
            "description": [
                "Batch-level data engineering quality metrics: raw vs clean counts, duplicates, null rate, schema drift, late arrivals, and freshness lag vs SLA."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "batch_date", "description": ["Batch date (YYYY-MM-DD)."], "enable_format_assistance": True},
                    {"column_name": "feed_name", "description": ["Feed name (booking_events or partner_settlements)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "raw_row_count", "description": ["Total rows ingested in Bronze for the batch."]},
                    {"column_name": "clean_row_count", "description": ["Deduplicated valid rows promoted to Silver."]},
                    {"column_name": "quarantined_row_count", "description": ["Rows isolated in ops.quarantine_records."]},
                    {"column_name": "duplicate_row_count", "description": ["Duplicate rows collapsed by Silver Auto CDC."]},
                    {"column_name": "duplicate_rate_pct", "description": ["Percentage of duplicate rows in raw batch."]},
                    {"column_name": "null_rate_pct", "description": ["Percentage of rows with critical null fields."]},
                    {"column_name": "rescued_schema_drift_count", "description": ["Rows with _rescued_data or drifted schema version."]},
                    {"column_name": "late_arrival_count", "description": ["Events arriving >= 1 day after event_ts."]},
                    {"column_name": "avg_amount_usd", "description": ["Average fare/gross amount in USD for the batch."]},
                    {"column_name": "max_freshness_lag_min", "description": ["Max delay in minutes past batch anchor."]},
                    {"column_name": "freshness_sla_minutes", "description": ["Configured freshness SLA limit in minutes (60)."]},
                    {"column_name": "freshness_breach_flag", "description": ["True when max_freshness_lag_min exceeds SLA."]},
                    {"column_name": "dq_status", "description": ["Batch DQ verdict: PASS, WARN, or FAIL."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "owner_team", "description": ["Routing owner team from ops.pipeline_config."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "_computed_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.ops.model_validation_metrics",
            "description": [
                "Precision, Recall, F1, False Positive Rate, and HuberRegressor Volume Forecast MAE/MAPE per feed."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "feed_name", "description": ["Source feed name."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "precision_score", "description": ["Anomaly detection precision (0-1)."]},
                    {"column_name": "recall_score", "description": ["Anomaly detection recall (0-1)."]},
                    {"column_name": "f1_score", "description": ["Anomaly detection F1 score (0-1)."]},
                    {"column_name": "forecast_mape_pct", "description": ["Mean Absolute Percentage Error (%) of volume forecasting model."]},
                    {"column_name": "evaluated_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.ops.pipeline_config",
            "description": [
                "Metadata-driven SLA contracts, DQ thresholds, routing owner teams, and downstream Gold dependencies per Travel feed."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "feed_name", "description": ["Source feed name."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "file_format", "description": ["Expected file format (jsonl or csv)."]},
                    {"column_name": "freshness_sla_minutes", "description": ["Max allowed batch lag in minutes."]},
                    {"column_name": "max_null_rate_pct", "description": ["Max allowed critical null percentage."]},
                    {"column_name": "max_duplicate_rate_pct", "description": ["Max allowed duplicate percentage."]},
                    {"column_name": "owner_team", "description": ["Responsible team for incident routing."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "downstream_gold_tables", "description": ["Downstream Gold tables impacted by defects in this feed."]},
                    {"column_name": "_loaded_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.ops.quarantine_records",
            "description": [
                "Zero-loss quarantine holding every record rejected by Silver DQ checks with reason codes, rescued schema drift payload, and USD exposure."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "feed_name", "description": ["Source feed name."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "batch_date", "description": ["Batch date (YYYY-MM-DD)."], "enable_format_assistance": True},
                    {"column_name": "record_key", "description": ["Business key (booking_id or settlement_id)."]},
                    {"column_name": "partner_code", "description": ["Partner code."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "primary_rule_failed", "description": ["Primary DQ rule violated."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "amount_usd_at_risk", "description": ["Dollar value of the quarantined record."]},
                    {"column_name": "quarantine_status", "description": ["Review status (OPEN, APPROVED_REPLAY, DISMISSED)."], "enable_entity_matching": True, "enable_format_assistance": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.ops.triage_incidents",
            "description": [
                "AI-summarized anomaly triage incidents grounded in batch metrics, feature attributions, and quarantined payloads."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "incident_id", "description": ["Unique incident identifier."]},
                    {"column_name": "batch_date", "description": ["Batch date."], "enable_format_assistance": True},
                    {"column_name": "feed_name", "description": ["Source feed name."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "severity", "description": ["Incident severity (MEDIUM, HIGH, CRITICAL)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "root_cause_category", "description": ["AI root cause classification (SOURCE_DATA_DEFECT, SCHEMA_DRIFT, FRESHNESS_DELAY, TRANSIENT_TECH)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "ai_evidence_summary", "description": ["Concise AI summary grounded in actual run evidence."]},
                    {"column_name": "recommended_next_action", "description": ["Recommended safe remediation next step."]},
                    {"column_name": "incident_status", "description": ["Workflow status (OPEN, APPROVED_SAFE_ACTION, RESOLVED)."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "owner_team", "description": ["Responsible team."], "enable_entity_matching": True, "enable_format_assistance": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
        {
            "identifier": f"{catalog}.ops.volume_forecasts",
            "description": [
                "HuberRegressor expected daily volume, 95% upper/lower surge bounds, residual %, and next-day predictive risk forecast."
            ],
            "column_configs": sorted(
                [
                    {"column_name": "batch_date", "description": ["Batch or forecast date."], "enable_format_assistance": True},
                    {"column_name": "feed_name", "description": ["Source feed name."], "enable_entity_matching": True, "enable_format_assistance": True},
                    {"column_name": "is_future_forecast", "description": ["True for next-day predictive forecast row."]},
                    {"column_name": "actual_row_count", "description": ["Observed raw row count (NULL for future forecast)."]},
                    {"column_name": "predicted_row_count", "description": ["ML-predicted expected row count."]},
                    {"column_name": "predicted_upper_bound", "description": ["Upper normal volume ceiling."]},
                    {"column_name": "surge_band_breach", "description": ["True when observed volume exceeds predicted bounds."]},
                    {"column_name": "scored_at", "exclude": True},
                ],
                key=lambda c: c["column_name"],
            ),
        },
    ]

    sample_questions_text = [
        "Can we trust the latest Travel bookings and settlement data?",
        "What is total booking revenue and cancellation rate by partner?",
        "Show ML anomaly risk scores, surge predictions, and model validation accuracy.",
        "List open triage incidents with AI root-cause summaries and recommended actions.",
        "Break down quarantined records by partner and failed DQ rule.",
        "Trace booking BKG-20261204-000001 from Bronze source file to Gold reconciliation.",
    ]
    sample_q_ids = sorted(_det_id(f"sq-{i}") for i in range(len(sample_questions_text)))
    sample_questions = [
        {"id": qid, "question": [text]} for qid, text in zip(sample_q_ids, sample_questions_text)
    ]

    example_pairs = [
        (
            "ex-partner-rev",
            "What is total booking revenue and cancellation rate by partner?",
            f"SELECT partner_name, category, SUM(total_bookings) AS bookings, ROUND(SUM(total_booking_value_usd), 2) AS total_value_usd, ROUND(AVG(cancellation_rate_pct), 2) AS avg_cancel_pct FROM {catalog}.gold.daily_travel_bookings GROUP BY partner_name, category ORDER BY total_value_usd DESC",
        ),
        (
            "ex-partner-recon",
            "Show partner settlement match rates, gross variance, and revenue at risk.",
            f"SELECT partner_code, partner_name, SUM(expected_settle_bookings) AS expected_bookings, SUM(settled_bookings) AS settled_bookings, ROUND(AVG(settlement_match_rate_pct), 2) AS match_rate_pct, ROUND(SUM(gross_variance_usd), 2) AS gross_variance_usd, SUM(quarantined_records) AS quarantined_rows, ROUND(SUM(revenue_at_risk_usd), 2) AS revenue_at_risk_usd FROM {catalog}.gold.partner_reconciliation GROUP BY partner_code, partner_name ORDER BY revenue_at_risk_usd DESC, gross_variance_usd DESC",
        ),
        (
            "ex-trust",
            "Can we trust the latest Travel bookings and settlement data?",
            f"SELECT batch_date, feed_name, trust_status, dq_status, dq_pass_rate_pct, quarantined_row_count, quarantined_amount_usd, max_freshness_lag_min, trust_reason FROM {catalog}.gold.data_trust_status ORDER BY batch_date DESC, feed_name LIMIT 10",
        ),
        (
            "ex-anomaly-scores",
            "Show ML anomaly risk scores, surge predictions, and model validation accuracy.",
            f"SELECT a.batch_date, a.feed_name, a.anomaly_score, a.risk_level, a.anomaly_pattern, a.predicted_row_count, a.volume_residual_pct, a.top_contributing_signals FROM {catalog}.ops.anomaly_scores a ORDER BY a.batch_date DESC, a.anomaly_score DESC LIMIT 10",
        ),
        (
            "ex-triage-incidents",
            "List open triage incidents with AI root-cause summaries and recommended actions.",
            f"SELECT incident_id, batch_date, feed_name, severity, anomaly_score, root_cause_category, owner_team, quarantined_row_count, quarantined_amount_usd, ai_evidence_summary, recommended_next_action, incident_status FROM {catalog}.ops.triage_incidents ORDER BY anomaly_score DESC, batch_date DESC",
        ),
        (
            "ex-quarantine",
            "Break down quarantined records by partner and failed DQ rule.",
            f"SELECT feed_name, partner_code, primary_rule_failed, COUNT(*) AS quarantined_count, ROUND(SUM(amount_usd_at_risk), 2) AS total_risk_usd FROM {catalog}.ops.quarantine_records GROUP BY feed_name, partner_code, primary_rule_failed ORDER BY quarantined_count DESC",
        ),
        (
            "ex-trace",
            "Trace booking BKG-20261204-000001 from Bronze source file to Gold reconciliation.",
            f"SELECT booking_id, batch_date, partner_code, booking_status, booking_gross_usd, settlement_id, gross_amount_usd, fare_variance_usd, reconciliation_status, booking_source_file, booking_record_hash, settlement_source_file FROM {catalog}.gold.booking_traceability WHERE booking_id = 'BKG-20261204-000001'",
        ),
    ]
    example_question_sqls = sorted(
        [{"id": _det_id(k), "question": [q], "sql": [s]} for k, q, s in example_pairs],
        key=lambda x: x["id"],
    )

    measures = sorted(
        [
            {
                "id": _det_id("m-rev"),
                "alias": "total_booking_revenue_usd",
                "display_name": "Total Booking Revenue (USD)",
                "sql": ["SUM(daily_travel_bookings.total_booking_value_usd)"],
                "synonyms": ["revenue", "gross bookings value"],
            },
            {
                "id": _det_id("m-risk"),
                "alias": "total_revenue_at_risk_usd",
                "display_name": "Total Revenue at Risk (USD)",
                "sql": ["SUM(partner_reconciliation.revenue_at_risk_usd)"],
                "synonyms": ["quarantined exposure", "at risk dollars"],
            },
        ],
        key=lambda x: x["id"],
    )

    filters = sorted(
        [
            {
                "id": _det_id("f-hold"),
                "display_name": "Non-trusted batches",
                "sql": ["data_trust_status.trust_status IN ('DEGRADED', 'HOLD')"],
            },
            {
                "id": _det_id("f-sla"),
                "display_name": "Freshness SLA breached",
                "sql": ["batch_dq_metrics.freshness_breach_flag = true"],
            },
        ],
        key=lambda x: x["id"],
    )

    return {
        "version": 2,
        "config": {"sample_questions": sample_questions},
        "data_sources": {
            "tables": sorted(tables, key=lambda t: t["identifier"]),
        },
        "instructions": {
            "text_instructions": [
                {
                    "id": _det_id("text-global"),
                    "content": [
                        "Use Gold and Ops tables for all metrics, counts, DQ rates, trust status, ML anomaly scores, HuberRegressor forecasts, AI triage incidents, SLA owners, and record lineage.",
                        "Trust badge rules: TRUSTED = all DQ & SLA checks passed; DEGRADED = non-critical quarantine warnings; HOLD = critical DQ fail, freshness SLA breach, schema drift, or pass rate < 95%.",
                        "Safe remediation policy: quarantined records are never auto-deleted; operators inspect evidence and approve replay/hold actions in the DE-057 Triage App.",
                        "Default ordering for batch history is ORDER BY batch_date DESC.",
                    ],
                }
            ],
            "example_question_sqls": example_question_sqls,
            "sql_snippets": {"measures": measures, "filters": filters},
        },
    }


def main() -> None:
    out_path = Path(__file__).resolve().parents[2] / "genie" / "genie_agent.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    payload = build_genie_space_payload(catalog="jayadheep_r")
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"Wrote Genie space config to {out_path} ({len(payload['data_sources']['tables'])} tables)")


if __name__ == "__main__":
    main()
