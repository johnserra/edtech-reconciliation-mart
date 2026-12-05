# Postmortem — EdTech Learner & Revenue Reconciliation Mart

## 1. What Worked Well

- **Grain-first intermediate modeling (`int_enrollment_revenue_bridge` & `int_billing_events_attributed`):** Aggregating matched billing events to one row per `enrollment_id` before joining back to LMS enrollments completely eliminated installment fan-out across `31,622` multi-installment enrollments (`35.14%` of `90,000` enrollments). A naive left join inflated list tuition from `$120,137,150.00` to `$178,257,200.00` (`+$58,120,050.00` / `+48.38%`), whereas `fct_enrollments` and `fct_revenue_reconciliation` tie to exact penny truth across every month and track (`$0.00` bridge residual across all `127` month-track rows).
- **Automated `dbt` reconciliation & negative-case validation (`142` tests on `dev`, `159` nodes on `fixture`, negative suite of `1` clean baseline + `7` data mutations, all behaving as expected):**
  - Separating raw webhook conflict detection (`assert_consistent_webhook_payloads` over `normalized_billing_deliveries`) from deduplication (`stg_billing_invoices`) ensured conflicting duplicate deliveries (even with equal amounts across different enrollment IDs) fail before staging can drop a delivery.
  - Enforcing strict negative signs on `refund`, `discount`, and `chargeback` rows prevented positive-amount errors from silently inflating net cash while maintaining zero bridge residual.
  - Injecting real SQL mutations into isolated UUID BigQuery datasets (`scripts/verify_negative_validation_cases.py`) proved each test fails for the right reason without relying on brittle Python predicate duplicates.
- **BigQuery partitioning (`enrolled_date_utc`) and clustering (`course_track`, `cohort_id`):** With query cache disabled (`use_query_cache=False`), querying Q3 2025 enrollments for two tracks (`docs/bigquery_benchmark.sql`) processed **`778,136` bytes (`0.74 MiB`)** on partitioned/clustered `fct_enrollments` vs **`6,192,138` bytes (`5.91 MiB`)** on an unpartitioned baseline copy—**`5,414,002` fewer bytes (`87.43%` reduction)**. The comparison measures partitioning and clustering together, and at this table size both jobs billed BigQuery's `10 MiB` minimum, so it shows pruning working rather than a realized cost saving.
- **Transactional raw ingestion (`scripts/load_raw_to_bigquery.py`):** Hashing and copying raw CSVs into immutable `0400` per-run snapshots before loading exclusive 1h-TTL staging tables and swapping all three `raw_edtech` tables inside a single BigQuery `BEGIN TRANSACTION ... ASSERT ... COMMIT` block eliminated partial-generation drift across LMS, Billing, and CRM tables.

---

## 2. Constraints & Surprises Encountered

- **BigQuery Sandbox vs. Free Tier ($1 Budget Alert):** BigQuery Sandbox blocks DML (`MERGE`, `UPDATE`, `DELETE`) and multi-statement transactions. We enabled Free Tier billing (`10 GB` storage / `1 TB` queries free monthly) backed by a **`$1/month` Cloud Billing budget alert** (`johnserra-edtech-mart-1usd-monthly`) and a least-privilege service account (`edtech-dbt-runner`, `roles/bigquery.dataEditor` + `roles/bigquery.jobUser`), unlocking atomic transactions and `dbt` merge capabilities at `$0` spend.
- **Civil-month vs. UTC month boundaries & DST ambiguities:** BigQuery `PARSE_DATETIME` + `TIMESTAMP(..., timezone_name)` cleanly resolved bidirectional boundary drift (`189` `Europe/Istanbul` early-month enrollments shifting into the prior UTC month and `211` `America/New_York` late-month enrollments shifting into the next UTC month out of `12,741` boundary enrollments), while requiring DST fall-back/spring-forward gap suppression in `scripts/generate_edtech_data.py` and fixture-target scoping on `dbt` unit tests (`ut_stg_lms_enrollments_civil_month_drift` vs `_raw`).
- **CI artifact & Tableau Public extract constraints:**
  - Free Tableau Public has no native Linux desktop app and cannot connect live to BigQuery or upload raw `.twbx` packages via browser. We solved both by pairing CI-provenanced CSVs (`FOR SYSTEM_TIME AS OF @snapshot_ts`) with a zero-dependency streaming OOXML writer (`scripts/xlsx_exporter.py` -> `edtech_reconciliation_tableau.xlsx`, drag-and-drop compatible with Tableau Public Web Authoring).
  - Unfiltered `gh run list --branch main` queries can be shadowed by fork PRs whose source branch is also `main`, and SQL `NULLIF` is invalid in Tableau calculated fields. We locked `--fetch-latest-ci` / `--github-run-id` to verified `push`/`workflow_dispatch` runs on `main` and switched all four Tableau division guards to native `IF SUM([denom]) <> 0 THEN ... END` conditionals.

---

## 3. What I Would Change in Production

- Replace flat CSV / `.xlsx` exports with live tools split by audience: **Lightdash** over `fct_enrollments` and `fct_lead_conversion` for leadership metrics (it reads the `dbt` project directly, so metric definitions live beside the tests), and **BigQuery Connected Sheets** over `fct_revenue_reconciliation` and `int_orphan_billing_events` for Finance's month-end bridge and orphan triage. Add **BigQuery BI Engine** and incremental models (`materialized='incremental'`) as volume grows.
- Add `dbt` model contracts (`contract: { enforced: true }`) and **SCD Type 2 `dbt snapshot` tables** to preserve historical status transitions (`active` -> `completed` / `refunded`) instead of point-in-time extract overwrites.
- Orchestrate scheduled raw ingestion and `dbt build` in **Cloud Composer / Dagster** with `dbt source freshness` SLAs and Slack alerts whenever `fct_revenue_reconciliation` flags any row `action_required`.
