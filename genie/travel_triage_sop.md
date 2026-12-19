# DE-057 Travel Data Anomaly Triage — Standard Operating Procedure (SOP)

## 1. Feed Ownership & SLA Contracts
- **`booking_events` (JSONL Operational Stream)**:
  - **Owner Team**: `booking-platform-eng`
  - **Freshness SLA**: 60 minutes from batch anchor
  - **Max Null Rate**: 2.0% | **Max Duplicate Rate**: 2.0%
  - **Downstream Impact**: `jayadheep_r.gold.daily_travel_bookings`, `jayadheep_r.gold.partner_reconciliation`
- **`partner_settlements` (CSV Partner File Exchange)**:
  - **Owner Team**: `partner-finance-ops`
  - **Freshness SLA**: 60 minutes from batch anchor
  - **Max Null Rate**: 1.5% | **Max Duplicate Rate**: 1.5%
  - **Downstream Impact**: `jayadheep_r.gold.partner_reconciliation`, `jayadheep_r.gold.data_trust_status`

## 2. Dataset Trust Status Definitions (`gold.data_trust_status`)
- **`TRUSTED`**: All schema, completeness, uniqueness, and freshness SLA checks passed (`dq_status = 'PASS'`). Safe for downstream executive reporting and partner payouts.
- **`DEGRADED`**: Non-critical quarantine rows present (`dq_status = 'WARN'`, `dq_pass_rate_pct >= 95.0%`), no schema drift, and freshness SLA met. Usable with caution; inspect `ops.quarantine_records`.
- **`HOLD`**: Critical DQ failure (`dq_status = 'FAIL'`), freshness SLA breach, schema drift (`_rescued_data` > 0), or pass rate < 95.0%. Do **not** release partner payouts until triaged.

## 3. Incident Root-Cause Classification & Triage Playbook
- **Volume Surge + Null Spike (`NULL_CUSTOMER_ID`, `INVALID_FARE_AMOUNT`)**:
  - Likely upstream partner API or ingestion serialization regression.
  - Action: Route to `booking-platform-eng`, isolate partner in `ops.quarantine_records`, notify partner technical contact.
- **Distribution Shift + Duplicate Replay (`NEGATIVE_OR_ZERO_NET_PAYABLE`, `ARITHMETIC_MISMATCH`, high `duplicate_rate_pct`)**:
  - Likely partner SFTP batch re-transmission or currency/sign inversion in settlement export.
  - Action: Route to `partner-finance-ops`, place affected batch on `HOLD`, verify Silver Auto CDC deduplication, request corrected settlement file.
- **Schema Drift (`SCHEMA_DRIFT_OR_RESCUED`, `_rescued_data IS NOT NULL`)**:
  - Unannounced upstream schema change (e.g., new fields or renamed fare columns). Raw payload is preserved in Bronze `_rescued_data` and Quarantine with zero silent loss.
  - Action: Route to `booking-platform-eng`, review `_rescued_data` keys, approve schema mapping update before replaying quarantined records.
- **Freshness / SLA Breach (`freshness_breach_flag = true`)**:
  - Delayed partner file arrival exceeding 60-minute SLA.
  - Action: Check upstream SFTP transfer logs, distinguish transient delivery delay vs missing partner cut-off, notify finance consumers.

## 4. Safe Remediation & Human-in-the-Loop Policy
- **No automated destructive edits**: Quarantined records are never silently dropped or auto-deleted.
- **Required approval**: Any quarantine replay, downstream publish hold, or schema backfill must be reviewed with supporting evidence (DQ metrics, anomaly score breakdown, and sample quarantined payloads) and explicitly approved in the **DE-057 Triage App** (logged to `ops.triage_actions_audit`).
