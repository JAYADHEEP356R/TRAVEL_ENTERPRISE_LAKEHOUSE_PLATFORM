# DE-057 Demo Recording Walkthrough Script (~4 Minutes)

## 1. Problem & Architecture Framing (0:00 – 0:45)
- Open **README.md Architecture Diagram** & **Databricks Workflows** view showing `de057_master_orchestrator` (`Bronze SDP` → `Silver SDP` → `Gold SDP` → `MLflow 3 Train/Score/AI Triage` → `Dashboards`).
- Emphasize: Travel enterprises ingest multi-format feeds (JSONL event streams + CSV partner files). Instead of silent drops or pipeline crashes, every defect is quarantined with SHA-256 lineage and explained quantitatively before human approval.

## 2. Happy Path vs. Controlled Fault Execution (0:45 – 1:45)
- Open **Dashboard 1 (`DE-057 Travel Revenue & Operations Executive`)**: show clean 15-day booking volume trends, top travel routes, and Partner Financial Reconciliation (`85.05%` baseline match rate).
- Open **Dashboard 2 (`DE-057 Pipeline Health, Data Quality & Anomaly Triage`)**:
  - Point to the 15 baseline days (`2026-12-04`..`2026-12-18`) at `100%` DQ pass rate and `LOW` anomaly scores (`7.2`–`19.9`), contrasted with **Day 16 (`2026-12-19`)** and **Day 17 (`2026-12-20`)** flipping to **`HOLD`**:
    - Volume surge (`1,162` rows vs `425.5` predicted) + `248` null `customer_id` rows (`$40,505.31` at risk on `AIR-INDIGO`)
    - `25.91%` duplicate replay + `20` negative/extreme amounts on `HTL-MARRIOTT`
    - `174` evolved `v1.1` schema records captured in Bronze `_rescued_data` (`loyalty_tier_v2`, `total_fare_amt`)
    - `195m` arrival freshness breach on settlements (`3.25x` SLA)

## 3. MLflow 3 Explainability & LLM Tracing (1:45 – 2:30)
- Open **MLflow 3 Experiment (`3902531701027202`)**:
  - Show registered Unity Catalog `@prod` models (`travel_volume_forecaster@prod v2`, `travel_anomaly_detector@prod v2`) and `F1 = 1.000` / `MAPE = 2.21%` metrics.
  - Open the verified **MLflow 3 Trace (`868bd081bba6874c0eaec86892835551`)** stored in UC Delta tables (`3902531701027202_otel_spans`), showing the 4 `LLM` child spans (`claude-haiku-5-5`) with exact input metrics and JSON incident classifications.

## 4. Travel Guard 360 App, Traceability & Safe Approval (2:30 – 3:30)
- Open **Travel Guard 360 App (`https://de057-travel-triage-7474644116043573.aws.databricksapps.com`)**:
  - Show **Executive pulse** KPIs, Volume & Surge Pulse Chart, and Executive Briefing cards.
  - Switch to **Incident triage & AI** → pick `INC-20261219-BOOKING_EVENTS` → inspect the 7-feature bar chart (`volume_z=+36.81`, `null_ratio=10.67x`), quarantined `AIR-INDIGO` rows, and submit **DRY_RUN_QUARANTINE_REPLAY** (`SAFE_DRY_RUN`) → verify instant update!
  - Switch to **Record traceability** → trace a sample `booking_id` back to its Bronze `_source_file` and `_record_hash`.
  - Switch to **Audit & Genie** → verify the new immutable audit row in `ops.triage_actions_audit`, and close by showing the Outlook email triggered by Alert `3902531701018784` and asking Genie *"Which batches are currently on HOLD and how much revenue is at risk?"*.
