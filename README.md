# EdTech Learner & Revenue Reconciliation Mart (`dbt` + `BigQuery` + `Tableau`)

> **Status:** Week 1, Data-Export Pipeline & Tableau Public Workbook Complete — BigQuery marts reconciled (`142 / 142` `dev` tests, `159 / 159` `fixture` nodes), GitHub Actions CI + GitHub Pages `dbt docs` live, and two-tab Tableau Public workbook published (desktop + mobile verified). Walkthrough video recording and case-study post are queued next.

An end-to-end analytics engineering and BI portfolio project that reconciles multi-system EdTech data (LMS enrollments, billing invoices/refunds, and CRM leads) in **Google BigQuery** using **dbt Core**, automated data-quality tests, GitHub Actions CI, and **Tableau Public**.

---

## Why This Project Exists

In real EdTech and B2B organizations, revenue and active-student counts rarely match across the LMS, billing system, and CRM due to webhook retries, one-to-many installment fan-out, orphan refunds, and timezone cutoff drift. This project demonstrates a **Grain First** reconciliation architecture across the modern analytics stack:

- **`dbt Core` (`staging` -> `intermediate` -> `marts`):** Star-schema modeling, surrogate keys, schema contracts, `dbt` unit tests, custom singular reconciliation tests, and hosted `dbt docs` lineage.
- **`Google BigQuery`:** Explicit raw schemas, transactional multi-statement publication (`BEGIN TRANSACTION ... ASSERT ... COMMIT`), `DATE` partitioning (`enrolled_date_utc`) + clustering (`course_track, cohort_id`) on `fct_enrollments`, and measured cache-disabled bytes-processed reduction.
- **`Tableau Public`:** Single-file 6-sheet `.xlsx` (`edtech_reconciliation_tableau.xlsx`) and versioned CSV export pipeline with GitHub Actions CI provenance, supporting interactive metric selection, `FIXED` LOD student LTV analysis, and full tuition-to-cash reconciliation monitoring.

---

## Architecture

```text
Python Synthetic Generator (SEED=20261202 · 504,822 rows + 4 seeded defects + JSON truth manifest)
        │
        ▼  (0400 immutable CSV snapshots -> exclusive staging tables -> BigQuery atomic transaction)
Google BigQuery — raw_edtech (explicit schemas)
  • raw_lms_enrollments (90,000 rows)
  • raw_billing_invoices (299,822 raw deliveries / 292,326 distinct events)
  • raw_crm_leads (115,000 rows)
        │
        ▼  (dbt Core 1.12.8 + dbt_utils 1.4.2 + 140 data tests + 2 unit tests)
Google BigQuery — analytics_edtech
  ├── staging:      stg_lms_enrollments, stg_billing_invoices, stg_crm_leads
  ├── intermediate: int_billing_events_attributed, int_orphan_billing_events,
  │                 int_enrollment_revenue_bridge
  └── marts:        dim_students (40,713), dim_courses (10), fct_enrollments (90,000, partitioned+clustered),
                    fct_revenue_reconciliation (127), fct_lead_conversion (120)
        │
        ├──▶ GitHub Actions CI (.github/workflows/dbt_ci.yml) -> GitHub Pages `dbt docs` + retained test artifacts
        └──▶ Python CI-provenanced mart exporter -> data/exports/latest/{*.csv, edtech_reconciliation_tableau.xlsx}
```

---

## Live Artifacts

- **Hosted `dbt docs` (Lineage DAG):** https://johnserra.github.io/edtech-reconciliation-mart/
- **GitHub Actions CI (`dbt CI & Docs`):** https://github.com/johnserra/edtech-reconciliation-mart/actions/workflows/dbt_ci.yml
- **Tableau Public Workbook:** [Executive EdTech Health (Tab 1)](https://public.tableau.com/app/profile/john.serra1533/viz/EdTechRevenueLifecycleReconciliationMart/Dashboard1) · [Reconciliation & Data Quality Monitor (Tab 2)](https://public.tableau.com/app/profile/john.serra1533/viz/EdTechRevenueLifecycleReconciliationMart/Dashboard2)
- **2-Minute Walkthrough Video:** `Pending recording (script ready in docs/walkthrough_script.md)`
- **Case Study Article (`johnserra.com`):** `Pending publish`

---

## Tableau Public Dashboards

### Tab 1 — Executive EdTech Health
Tracks active enrollments (`27,563`, held by `20,964` distinct students), completion rate (`53.55%`), grain-safe net cash collected (`$107,777,994` across Dec 2025's `$4.55M` final cohort plus Jan–Feb 2026 post-cohort billing runoff), `FIXED` LOD student LTV by track, and blended CRM acquisition CAC.

![Tab 1 — Executive EdTech Health](docs/images/tableau_tab1_executive_health.png)

### Tab 2 — Reconciliation & Data Quality Monitor
Audits installment fan-out overstatement (`+$58,120,050` / `+48.38%` across a shared dollar axis), closes the list-tuition-to-net-cash bridge with `$0` residual (including `Change in unpaid tuition` and `93` orphan refunds totaling `-$4,575` isolated to `Unassigned`), tracks `7,496` deduplicated webhook retries, and surfaces `142 / 142` automated `dbt` CI test results.

![Tab 2 — Reconciliation & Data Quality Monitor](docs/images/tableau_tab2_reconciliation_monitor.png)

---

## Measured Metrics (Verified on BigQuery `analytics_edtech`)

| Metric | Before / Naive | After / Reconciled | Delta / Status |
|---|---:|---:|---:|
| List tuition overstatement from installment fan-out (`31,622` / `35.14%` multi-installment enrollments) | `$178,257,200.00` | `$120,137,150.00` (`$0.00` bridge residual) | `-$58,120,050.00` (`-48.38%` overstatement eliminated) |
| Duplicate webhook invoice deliveries caught | `7,496` excess retries (`2.50%` of `299,822` rows) | `0` duplicate events in marts | `100%` deduplicated & logged |
| Orphan refunds isolated to `Unassigned` (`reason_code`) | `93` orphan refunds (`-$4,575.00`) | `100%` isolated & flagged `action_required` | Zero hidden cash discrepancy (`$107,777,993.87` net cash) |
| Month-boundary timezone cutoff drift (`Europe/Istanbul` & `America/New_York`) | `400` / `12,741` boundary enrollments (`3.14%`) | Local vs UTC monthly diagnostic tracked per track | `$0.00` net full-range variance |
| BigQuery bytes processed (`docs/bigquery_benchmark.sql`, query cache OFF; partitioning + clustering combined, both jobs billed the `10 MiB` minimum) | `6,192,138` bytes (`5.91 MiB`) | `778,136` bytes (`0.74 MiB`) | `-5,414,002` bytes (`-87.43%`) |
| Automated `dbt` checks (`dev` / `fixture`) | — | `142 / 142` (`dev`) · `159 / 159` (`fixture`) | `100%` passing (plus negative suite: clean baseline passes, `7 / 7` data mutations fail as expected) |

---

## Reproduce End-to-End

### Prerequisites (Fresh Checkout)

```bash
# 1. Create a Python 3.12 virtual environment and install pinned dependencies
python3.12 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt

# 2. Configure shared GCP project ID and BigQuery service-account credentials
#    (`raw_edtech`, `analytics_edtech`, `analytics_edtech_fixture` must exist in `US` on your project)
export GCP_PROJECT_ID="johnserra"  # or your own GCP project ID (Free Tier billing enabled for BQ transactions)
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/gcp-sa-key.json"
```

Create the three `US` multi-region BigQuery datasets (`raw_edtech`, `analytics_edtech`, and `analytics_edtech_fixture`) once on a fresh project (this requires `roles/bigquery.user` or pre-provisioned datasets if the runner service account only holds `roles/bigquery.dataEditor` + `roles/bigquery.jobUser`; on `johnserra` they are already provisioned):

```bash
PYTHONPATH=scripts .venv/bin/python -c '
from google.cloud import bigquery
from bq_utils import ANALYTICS_DATASET, DEFAULT_LOCATION, DEFAULT_PROJECT, RAW_DATASET, build_client
client = build_client()
for ds_name in (RAW_DATASET, ANALYTICS_DATASET, "analytics_edtech_fixture"):
    ds = bigquery.Dataset(f"{DEFAULT_PROJECT}.{ds_name}")
    ds.location = DEFAULT_LOCATION
    client.create_dataset(ds, exists_ok=True)
'
```

Write `~/.dbt/profiles.yml` so `dbt` reads the same shared `GCP_PROJECT_ID` and `GOOGLE_APPLICATION_CREDENTIALS`, then install `dbt` packages:

```yaml
# ~/.dbt/profiles.yml
edtech_reconciliation_mart:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: service-account
      project: "{{ env_var('GCP_PROJECT_ID', 'johnserra') }}"
      dataset: analytics_edtech
      location: US
      keyfile: "{{ env_var('GOOGLE_APPLICATION_CREDENTIALS') }}"
      threads: 4
      job_execution_timeout_seconds: 300
      priority: interactive
    fixture:
      type: bigquery
      method: service-account
      project: "{{ env_var('GCP_PROJECT_ID', 'johnserra') }}"
      dataset: analytics_edtech_fixture
      location: US
      keyfile: "{{ env_var('GOOGLE_APPLICATION_CREDENTIALS') }}"
      threads: 4
      job_execution_timeout_seconds: 300
      priority: interactive
```

```bash
.venv/bin/dbt deps --project-dir dbt_project
```

### Pipeline & Verification Sequence

```bash
# 1. Run isolated fixture tests + models (159/159)
.venv/bin/dbt build --full-refresh --warn-error --project-dir dbt_project --target fixture

# 2. Generate deterministic synthetic extracts (504,822 rows + truth manifest)
.venv/bin/python scripts/generate_edtech_data.py

# 3. Atomically load raw tables into BigQuery and build + reconcile dev marts
PYTHONPATH=scripts .venv/bin/python scripts/load_raw_to_bigquery.py
.venv/bin/dbt build --full-refresh --warn-error --project-dir dbt_project --target dev --exclude resource_type:seed
PYTHONPATH=scripts .venv/bin/python scripts/verify_manifest_reconciliation.py

# 4. Run partition/cluster benchmark (query cache disabled) and negative validation harness
PYTHONPATH=scripts .venv/bin/python scripts/run_bigquery_benchmark.py
.venv/bin/python scripts/verify_negative_validation_cases.py

# 5A. Export Tableau bundle immediately after a local dev rebuild
#     (use 5A when reproducing locally in your own GCP project without configuring GitHub Actions):
PYTHONPATH=scripts .venv/bin/python scripts/export_marts_for_tableau.py --allow-local-dbt-run

# 5B. Or export a CI-provenanced bundle after GitHub Actions tests the current dev marts
#     (hosted project, or a fork configured with secret GCP_SA_KEY, Actions variable
#      GCP_PROJECT_ID matching Step 2, and GitHub Pages source set to GitHub Actions):
GITHUB_REPO="johnserra/edtech-reconciliation-mart"  # or "OWNER/REPO" on your fork
gh workflow run dbt_ci.yml --repo "$GITHUB_REPO" --ref main
gh run list --repo "$GITHUB_REPO" --workflow dbt_ci.yml --branch main --event workflow_dispatch --limit 5
# Copy the newly dispatched run's DATABASE_ID from the output above before watching:
RUN_ID="<new_workflow_run_id>"
gh run watch "$RUN_ID" --repo "$GITHUB_REPO" --exit-status
PYTHONPATH=scripts .venv/bin/python scripts/export_marts_for_tableau.py \
  --github-repo "$GITHUB_REPO" \
  --github-run-id "$RUN_ID"
```

---

## Repo Layout

```text
edtech-reconciliation-mart/
├── README.md                  # Portfolio overview, live artifact links & measured metrics
├── PROJECT_SPEC.md            # Schemas, 4 seeded defects, dbt grain & Tableau design spec
├── CHECKLIST.md               # Day 1–14 build checklist
├── POSTMORTEM.md              # Engineering trade-offs, bug fixes & production evolution
├── requirements.txt           # Exact pinned Python/dbt/BigQuery dependencies for CI
├── .github/workflows/         # GitHub Actions CI + GitHub Pages dbt docs deployment
├── dbt_project/               # dbt Core staging/intermediate/mart models, seeds, macros & tests
├── scripts/                   # Generator, atomic BQ loader, benchmark, exporters & test suites
├── tableau/                   # Tableau Public workbook build spec, LOD & calculated fields
└── docs/                      # Benchmark SQL/results, injected defect manifest & walkthrough script
```
