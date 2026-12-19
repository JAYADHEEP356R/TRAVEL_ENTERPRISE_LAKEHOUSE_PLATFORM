# DE-057: Travel Enterprise Data Anomaly Triage Service (`Travel Guard 360`)

> **Diggibyte AI Day Hackathon · DE-057: Data Anomaly Triage Service – Travel Edition 57**  
> An end-to-end **Databricks Medallion Lakehouse + MLflow 3 + Foundation Model AI Triage + AI/BI + Databricks App** platform that automatically detects volume surges, completeness failures, distribution shifts, schema drift, and freshness SLA breaches — while preventing silent data loss and enforcing human-in-the-loop safe remediation.

---

## Live Workspace Deployment (`jayadheep_r` Catalog)

| Component | Name / ID | Link |
| :--- | :--- | :--- |
| **Databricks App (UI)** | `de057-travel-triage` | [Open Travel Guard 360 App](https://de057-travel-triage-7474644116043573.aws.databricksapps.com) |
| **Dashboard 1 (Business)** | `DE-057 Travel Revenue & Operations Executive` | [Published Dashboard 1](https://diggibyte.databricks.com/sql/dashboardsv3/01f1fb74fa08119f95aab79852e522d1/published?o=7474644116043573) |
| **Dashboard 2 (DQ & Ops)** | `DE-057 Pipeline Health, Data Quality & Anomaly Triage` | [Published Dashboard 2](https://diggibyte.databricks.com/sql/dashboardsv3/01f1fb7e32e6119680e5bb5a0e3c8375/published?o=7474644116043573) |
| **Genie Agent (NL SQL)** | `DE-057 Travel Data Anomaly Triage Agent` | [Open Genie Space](https://diggibyte.databricks.com/genie/rooms/01f1fb7323e4156a8ba91258000ff0ce?o=7474644116043573) |
| **MLflow 3 Experiment** | `/Users/jayadheep.r@diggibyte.com/de057_ml/travel_anomaly_mlflow` | [Experiment `3902531701027202`](https://diggibyte.databricks.com/ml/experiments/3902531701027202?o=7474644116043573) |
| **Master Orchestrator** | `de057_master_orchestrator` | [Lakeflow Master Job](https://diggibyte.databricks.com/jobs/245521174048374?w=7474644116043573) |
| **DQ Email Alert (v2)** | `de057_dq_failure_email_alert` | [Alert `3902531701018784`](https://diggibyte.databricks.com/sql/alerts-v2/3902531701018784?w=7474644116043573) |

---

## Architecture Overview

```mermaid
flowchart TB
    subgraph Landing["1. Raw Landing & Fault Staging (UC Volume)"]
        V1["booking_events/*.jsonl<br/>(Event Stream Feed)"]
        V2["partner_settlements/*.csv<br/>(Partner Financial Feed)"]
        VR["reference/*.csv<br/>(SLA Config & Dim Partners)"]
        VF["fault_scenarios/<br/>(Staged Day-16+ Faults)"] -.->|"inject_fault_scenario.py"| V1
    end

    subgraph Medallion["2. Three Separate Lakeflow SDP Pipelines"]
        B["Bronze SDP<br/>Auto Loader + schemaEvolutionMode='rescue'<br/>_source_file + _record_hash + _rescued_data"]
        S["Silver SDP<br/>Expectations + Auto CDC SCD1 Dedup<br/>Zero-Loss Split -> ops.quarantine_records<br/>Metadata Metrics -> ops.batch_dq_metrics"]
        G["Gold SDP<br/>daily_travel_bookings · partner_reconciliation<br/>booking_traceability · data_trust_status (TRUSTED/HOLD)"]
        B --> S --> G
    end

    subgraph Intelligence["3. MLflow 3 + UC @prod + AI Triage"]
        ML["HuberRegressor Forecaster (@prod)<br/>StandardScaler + IsolationForest (@prod)<br/>7-Feature Attribution + Surge Bounds"]
        AI["claude-haiku-5-5 (ai_query)<br/>Grounded Incident Briefs & Next Action<br/>MLflow 3 UC OTel Tracing"]
        ML --> AI
    end

    subgraph Consumption["4. Operational Visibility & Safe Governance"]
        D1["Dashboard 1: Travel Revenue Executive"]
        D2["Dashboard 2: Pipeline Health & DQ Ops"]
        GE["Genie Space (11 Gold + Ops Tables)"]
        AL["SQL Alert v2 -> Outlook Email"]
        APP["Travel Guard 360 App (FastAPI)<br/>Safe Approval -> ops.triage_actions_audit"]
    end

    V1 & V2 & VR --> B
    S --> AL
    S --> ML
    G & ML & AI --> D1 & D2 & GE & APP
```

---

## Effort Mix & Domain Mapping

| Domain (Weight) | Implemented Components |
| :--- | :--- |
| **Data Engineering (55%)** | Two multi-format raw feeds (`.jsonl` + `.csv`), metadata-driven SLA config (`ops.pipeline_config`), **3 separate Lakeflow SDP pipelines** (Bronze, Silver, Gold), Auto Loader `_rescued_data` schema evolution, Auto CDC SCD Type 1 deduplication, zero-loss append-flow `ops.quarantine_records`, 30+ batch metrics in `ops.batch_dq_metrics`, end-to-end `gold.booking_traceability`, Volume File Arrival Master Orchestrator, and SQL Alert v2 (`0 */5 * * * ?`). |
| **Data Science (15%)** | Seasonal residual **HuberRegressor** volume forecaster (`jayadheep_r.ops.travel_volume_forecaster@prod`) + 7-feature **StandardScaler + IsolationForest** anomaly detector (`jayadheep_r.ops.travel_anomaly_detector@prod`), **MLflow 3.18.2** nested experiment runs, UC OTel tracing (`verified=True`), per-feed Precision/Recall/F1/MAPE validation in `ops.model_validation_metrics`, and budget-safe `system.ai.claude-haiku-5-5` incident triage (`ai_query`) invoked only on flagged batches. |
| **Data Analytics & BI (15%)** | Two published **AI/BI Dashboards** ([travel_revenue_executive.lvdash.json](dashboard/travel_revenue_executive.lvdash.json) & [data_quality_triage.lvdash.json](dashboard/data_quality_triage.lvdash.json)) with multi-hue color grading and a curated **Genie Agent** ([genie_agent.json](genie/genie_agent.json)) over 11 Gold & Ops tables. |
| **Application Dev (15%)** | **Travel Guard 360** ([app/server.py](app/server.py) + [app/static/index.html](app/static/index.html)): FastAPI + Tailwind + Chart.js Databricks App featuring Executive Pulse KPIs, Volume/Surge dual-series chart, AI Incident Triage, 7-feature explainability, Quarantine `_rescued_data` viewer, Booking Traceability search, and Human-in-the-Loop Safe Approvals persisted to `ops.triage_actions_audit`. |

---

## Repository Structure

```text
DE057_DATA_ANOMALY_TRIAGE_TRAVEL/
├── databricks.yml                          # Databricks Asset Bundle root config
├── pyproject.toml                          # Python dependencies & pytest settings
├── README.md                               # Architecture, setup, metrics & reproduction guide
│
├── resources/                              # Lakeflow Jobs, Pipelines & Alerts (DABs)
│   ├── raw_landing.job.yml                 # Synthetic raw data + fault scenario generator job
│   ├── inject_fault.job.yml                # Controlled Day-16/17 fault injector job
│   ├── bronze_sdp.pipeline.yml             # Bronze Lakeflow SDP (Auto Loader + rescue)
│   ├── silver_sdp.pipeline.yml             # Silver Lakeflow SDP (DQ gates, Auto CDC, Quarantine)
│   ├── gold_sdp.pipeline.yml               # Gold Lakeflow SDP (Bookings, Recon, Lineage, Trust)
│   ├── anomaly_triage.job.yml              # MLflow 3 train, UC @prod scoring & AI triage job
│   ├── dq_alerts.alert.yml                 # SQL Alert v2 -> jayadheep.r@diggibyte.com
│   └── master_orchestrator.job.yml         # File-arrival Master DAG (Bronze->Silver->Gold->ML->BI)
│
├── src/
│   ├── data_gen/travel_raw_generator.py    # Synthetic Travel generator (seed=42, zero label leakage)
│   ├── pipeline/schemas.py                 # Explicit Spark StructType contracts
│   ├── pipelines/
│   │   ├── bronze_sdp/transformations/     # booking_events_raw.py, partner_settlements_raw.py, reference_tables.py
│   │   ├── silver_sdp/transformations/     # dim_partners.py, booking_events_silver.py, partner_settlements_silver.py, quarantine_and_dq_metrics.py
│   │   └── gold_sdp/transformations/       # daily_travel_bookings.py, partner_reconciliation.py, booking_traceability.py, data_trust_status.py
│   ├── intelligence/
│   │   ├── features.py                     # 7-feature engineering & hybrid SLA + IsolationForest scoring
│   │   ├── mlflow_utils.py                 # MLflow 3 experiment setup, UC OTel trace verification & URLs
│   │   ├── train_models.py                 # Nested MLflow 3 training + UC @prod registration
│   │   ├── anomaly_scorer.py               # Traced batch inference & surge forecasting
│   │   └── ai_triage.py                    # Traced claude-haiku-5-5 incident triage (budget-safe)
│   ├── jobs/
│   │   ├── setup_and_land_raw.py           # UC schema/volume bootstrap & raw landing entrypoint
│   │   └── inject_fault_scenario.py        # Copies staged fault_scenarios/ to trigger pipeline faults
│   └── genie/build_genie_config.py         # Deterministic Genie serialized_space v2 builder
│
├── app/                                    # Travel Guard 360 Databricks App (FastAPI + Tailwind + Chart.js)
│   ├── app.yaml                            # App runtime manifest & sql-warehouse binding
│   ├── requirements.txt                    # FastAPI, Uvicorn, Databricks SDK, Pandas
│   ├── run.py                              # Dynamic DATABRICKS_APP_PORT uvicorn launcher
│   ├── db.py                               # SQL Statement Execution queries & audit write helpers
│   ├── server.py                           # Cached REST API & static UI server
│   └── static/index.html                   # Meridian-style 6-view SPA interface
│
├── dashboard/
│   ├── travel_revenue_executive.lvdash.json # Dashboard 1 (Business Revenue & Reconciliation)
│   └── data_quality_triage.lvdash.json      # Dashboard 2 (DQ Health, ML Validation & Triage)
│
├── genie/
│   ├── genie_agent.json                    # Genie Space definition (11 curated Gold & Ops tables)
│   └── travel_triage_sop.md                # Incident routing & triage SOP reference
│
├── data/sample/                            # Reproducible 15-day baseline + 4 fault scenario files (4.4 MB)
├── docs/
│   ├── DE057-Travel-Guard-AI-Day-Hackathon-v2.pptx # 13-slide Diggibyte AI Day presentation deck (with all 10 live screenshots)
│   ├── DEMO_WALKTHROUGH.md                 # 4-minute hackathon demo recording script
│   ├── PRESENTATION_SLIDES.md              # Concise 8-slide hackathon presentation deck outline
│   └── generate_hackathon_ppt.py           # Python script generating the branded PPTX deck
└── tests/                                  # Pytest unit test suite (9 passing tests)
```

---

## Synthetic Data & Controlled Fault Results

All data is **100% synthetically generated** (`seed=42`) with **zero production data** and **no spoon-fed anomaly labels** in the raw feeds:
- **15-Day Happy-Path Baseline (`2026-12-04` .. `2026-12-18`)**:
  - `5,399` `booking_events` (`.jsonl`, incl. ~1.5% realistic late arrivals & ~0.5% duplicate events collapsed by Silver Auto CDC SCD1)
  - `4,279` `partner_settlements` (`.csv`)
  - Result: **30 / 30 batches `TRUSTED`**, `0` false-positive anomalies (`7.23` and `19.85` risk on Day 15), Forecast MAPE **`2.21%`** (`booking_events`) and **`3.25%`** (`partner_settlements`), Detector **F1 = `1.000`** (`Precision = 1.0`, `Recall = 1.0`).
- **4 Controlled Fault Scenarios Injected (`2026-12-19` & `2026-12-20`)**:

| Date | Feed | Scenario | Silver DQ & Quarantine (Zero Silent Loss) | Gold Trust | ML Risk (`@prod v2`) | AI Triage (`claude-haiku-5-5`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `2026-12-19` | `booking_events` | `volume_null_spike` | `1,162` raw (~3× surge) → `248` quarantined (`NULL_CUSTOMER_ID`, `AIR-INDIGO`, **`$40,505.31`** at risk) | `HOLD` | **`92.24` (`CRITICAL`)** — `volume_z=+36.81`, `null_ratio=10.67x SLA` | `SOURCE_DATA_DEFECT` |
| `2026-12-19` | `partner_settlements` | `dist_and_duplicates` | `440` raw → `114` duplicates collapsed (`25.91%`) + `20` quarantined (`HTL-MARRIOTT`, **`$9,759.29`** at risk) | `HOLD` | **`100.0` (`CRITICAL`)** — `dup_ratio=17.27x SLA`, `amount_z=+9.21` | `SOURCE_DATA_DEFECT` |
| `2026-12-20` | `booking_events` | `schema_drift` | `396` raw → `174` v1.1 rows preserved in `_rescued_data` (`SCHEMA_DRIFT_OR_RESCUED`) | `HOLD` | **`100.0` (`CRITICAL`)** — `schema_drift=1`, `quarantine=43.94%` | `SCHEMA_DRIFT` |
| `2026-12-20` | `partner_settlements` | `freshness_breach` | `312` clean rows, **`195.0 min` arrival lag** vs `60 min` SLA | `HOLD` | **`77.63` (`HIGH`)** — `freshness=3.25x SLA`, `volume_z=-1.67` | `FRESHNESS_DELAY` |

---

## Quickstart & Reproduction Guide

### 1. Prerequisites
- Databricks CLI (`>= v1.18.0`) authenticated to target workspace (`databricks auth login --host <HOST> --profile ai-day-hackathon`)
- Python `>= 3.11` and `uv` (or `pip`)
- Target Unity Catalog (`jayadheep_r`) and Serverless SQL Warehouse (`669a4420d259b98d`) configured in [databricks.yml](databricks.yml)

### 2. Run Local Automated Tests
```bash
uv run --with pytest --with pandas --with numpy --with scikit-learn --with fastapi --with httpx pytest -v
```
*(Verified: `9/9` tests passing across raw data generation, Bronze schemas, Huber + IsolationForest anomaly scoring, MLflow trace URLs, and FastAPI app endpoints.)*

### 3. Deploy & Run the Happy Path
```bash
databricks bundle validate --strict --profile ai-day-hackathon
databricks bundle deploy --profile ai-day-hackathon

# 1. Land synthetic 15-day clean baseline + staged fault scenarios
databricks bundle run de057_raw_data_landing --profile ai-day-hackathon

# 2. Run Master Orchestrator (Bronze -> Silver -> Gold -> MLflow 3 -> Dashboard Refresh)
databricks bundle run de057_master_orchestrator --profile ai-day-hackathon
```

### 4. Demonstrate Controlled Fault Injection
```bash
databricks bundle run de057_inject_fault_job --profile ai-day-hackathon
databricks bundle run de057_master_orchestrator --profile ai-day-hackathon
```

### 5. Deploy Databricks App (`de057-travel-triage`)
```bash
databricks workspace import-dir ./app /Workspace/Users/<YOU>/apps/de057-travel-triage --overwrite --profile ai-day-hackathon
databricks apps create de057-travel-triage --json '{"name":"de057-travel-triage","resources":[{"name":"sql-warehouse","sql_warehouse":{"id":"<WAREHOUSE_ID>","permission":"CAN_USE"}}]}' --profile ai-day-hackathon
# Grant the app Service Principal UC permissions on jayadheep_r.gold (SELECT) & jayadheep_r.ops (SELECT, MODIFY)
databricks apps deploy de057-travel-triage --source-code-path /Workspace/Users/<YOU>/apps/de057-travel-triage --profile ai-day-hackathon
```

---

## Explicit Assumptions & Governance Safeguards
- **Synthetic Data Only**: All airline, hotel, cruise, and car rental entities (`AIR-INDIGO`, `HTL-MARRIOTT`, etc.) use synthetic faker/seeded distributions (`seed=42`).
- **No Auto-Destructive Remediation**: Quarantine replays and downstream publish holds require explicit operator approval (`SAFE_DRY_RUN` / `GOVERNED_HOLD_GATE`) logged immutably into `jayadheep_r.ops.triage_actions_audit`.
- **Budget Guardrail**: LLM calls (`system.ai.claude-haiku-5-5`) are gated strictly to anomalous/DQ-failed batches (`\$0.00` spend on healthy runs; `4` calls total across the multi-fault demo).
- **Platform Note**: Lakebase OLTP is disabled on the hackathon workspace (`LAKEBASE_NOT_ENABLED`), so the Triage App uses the Serverless SQL Warehouse directly; Lakebase Synced Tables is documented as a sub-second serving enhancement in [docs/PRESENTATION_SLIDES.md](docs/PRESENTATION_SLIDES.md).
