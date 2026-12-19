# DE-057 Presentation Outline: Travel Guard 360

## Slide 1: Problem Statement & Business Context
- **DE-057**: Data Anomaly Triage Service – Travel Edition 57 (`55% DE | 15% DS | 15% BI | 15% App`)
- Travel enterprises rely on fragmented partner CSVs and event JSONL streams; manual spreadsheet checks delay incident detection and blur source vs. transient vs. downstream failures.
- **Objective**: Measurable data trust with zero silent loss, idempotent retries, explainable ML risk scoring, AI evidence triage, and human-approved remediation.

## Slide 2: End-to-End Lakehouse Architecture
- **Three Separate Lakeflow SDP Pipelines**: `Bronze` (Auto Loader + `rescue` + SHA-256 hash) → `Silver` (9+ expectations, Auto CDC SCD1 dedup, zero-loss `ops.quarantine_records`) → `Gold` (Business aggregates, Partner Reconciliation, `booking_traceability`, `data_trust_status`).
- **Event-Driven Orchestration**: `de057_master_orchestrator` chains SDP pipelines → MLflow 3 job → parallel refresh of both AI/BI Dashboards + `0 */5 * * * ?` Outlook alert.

## Slide 3: Data Engineering Highlights (`55%`)
- Multi-format ingestion (`booking_events/*.jsonl`, `partner_settlements/*.csv`) driven by `ops.pipeline_config`.
- Zero silent data loss: malformed/drifted records split cleanly into `ops.quarantine_records` via `@dp.append_flow`.
- Full end-to-end record traceability (`_source_file`, `_record_hash`, Gold settlement variance) + idempotent replay handling via Auto CDC.

## Slide 4: Explainable Intelligence Layer (`15% DS`)
- **Seasonal Volume Forecaster**: `HuberRegressor` (`jayadheep_r.ops.travel_volume_forecaster@prod`) predicts expected daily volume & upper/lower surge bands (`MAPE: 2.21% / 3.25%`).
- **Anomaly Detector**: `StandardScaler + IsolationForest` (`travel_anomaly_detector@prod`, `F1 = 1.000`) over 7 SLA-normalized features (`volume_z`, `amount_z`, `null_ratio`, `dup_ratio`, `freshness_ratio`, `schema_drift_flag`, `iso_score`).
- **MLflow 3.18.2 + UC OTel Tracing**: Grounded `system.ai.claude-haiku-5-5` triage invoked **only** on flagged batches, tracing every LLM prompt/response into `jayadheep_r.ops.*_otel_spans`.

## Slide 5: Controlled Fault Injection Results (`2026-12-19` & `2026-12-20`)
- **Happy Path (Days 1–15)**: `30/30` batches `TRUSTED`, `0` false positives.
- **Volume & Null Spike**: `1,162` rows (~3× surge), `248` `AIR-INDIGO` rows quarantined (`$40,505.31`), Score `92.24`.
- **Distribution & Duplicates**: `114` duplicates collapsed (`25.91%`), `20` `HTL-MARRIOTT` rows quarantined (`$9,759.29`), Score `100.0`.
- **Schema Drift (`v1.1`)**: `174` rows preserved in `_rescued_data` (`loyalty_tier_v2`, `total_fare_amt`), Score `100.0`.
- **Freshness Breach**: `195.0m` lag detected (`3.25x SLA`), Score `77.63`.
- **Alert v2 (`3902531701018784`)**: Transitioned to `TRIGGERED` and dispatched Outlook email alert.

## Slide 6: BI, Genie & Travel Guard 360 App (`30% BI + Dev`)
- **2 AI/BI Dashboards** (`Executive Revenue` + `DQ & Anomaly Operations`).
- **Curated Genie Agent**: Instant natural-language SQL Q&A over 11 Gold & Ops tables.
- **Travel Guard 360 (FastAPI App)**: Meridian-grade 6-view console with controlled human approvals written to `ops.triage_actions_audit` (`ACT-3A974B932E` verified).

## Slide 7: Business Value Demonstrated
- Prevents **$50,264.60** in defective partner records from silently corrupting Gold financial ledgers.
- Cuts MTTR from hours of manual CSV cross-checking to **< 1 minute** via quantified 7-feature attribution + grounded LLM summaries + instant Outlook alerts.
- Guarantees full compliance auditability from raw source file hash to operator approval timestamp.

## Slide 8: Assumptions, Limitations & Next Steps
- **Assumptions**: Synthetic seeded travel dataset (`seed=42`); SLAs centralized in `partner_sla_master.csv`; destructive actions restricted to safe dry-run/hold gates.
- **Platform Limitation**: Lakebase OLTP (`LAKEBASE_NOT_ENABLED`) and Genie UC Volumes are disabled in the hackathon workspace.
- **Future Roadmap**: Sync `triage_incidents` & `booking_traceability` into Lakebase Postgres for sub-second lookups, add automated PR schema-evolution approval for verified `v1.1` drifts, and tune dynamic seasonality over 90-day history.
