# EdTech Learner & Revenue Reconciliation Mart (`dbt` + `BigQuery` + `Tableau`)

> **Status:** Starter scaffold / Week 1 Day 1 ready (unbuilt — fill in measured metrics, live URLs, and screenshots as each milestone completes).

An end-to-end analytics engineering and BI portfolio project that reconciles multi-system EdTech data (LMS enrollments, billing invoices/refunds, and CRM leads) in **Google BigQuery** using **dbt Core**, automated data-quality tests, GitHub Actions CI, and a live 2-tab **Tableau Public** dashboard.

## Why This Project Exists

In real EdTech and B2B organizations, revenue and active-student counts rarely match across the LMS, billing system, and CRM due to webhook retries, one-to-many installment fan-out, orphan refunds, and timezone cutoff drift. This project demonstrates a **Grain First** reconciliation architecture across the modern analytics stack:

- **`dbt Core` (`staging` → `intermediate` → `marts`)** with star-schema modeling, surrogate keys, schema tests, custom singular reconciliation tests, and hosted `dbt docs` lineage.
- **`Google BigQuery`** with date partitioning, clustering, and measured before/after bytes-scanned optimization.
- **`Tableau Public`** with a 2-tab Executive + Data Quality & Reconciliation dashboard using LOD expressions (`FIXED` / `INCLUDE`) and interactive parameters.

## Architecture

```text
Python Synthetic Generator (deterministic seed + 4 injected data defects)
        │
        ▼  (raw CSV / Parquet load)
Google BigQuery — raw dataset
  • raw_lms_enrollments
  • raw_billing_invoices
  • raw_crm_leads
        │
        ▼  (dbt Core + dbt_utils + custom singular tests)
Google BigQuery — analytics dataset
  ├── staging:      stg_lms_enrollments, stg_billing_invoices, stg_crm_leads
  ├── intermediate: enrollment lifetime totals and orphan billing events
  └── marts:        dim_students, dim_courses, fct_enrollments, fct_revenue_reconciliation
                    fct_lead_conversion (channel and lead-creation month)
        │
        ├──▶ GitHub Actions CI (`dbt parse`, `dbt build`, `dbt test`, GitHub Pages `dbt docs`)
        └──▶ Python mart export (CSV / Google Sheets) ──▶ Tableau Public (2-tab live dashboard)
```

## Live Artifacts *(populate as built)*

- **Hosted `dbt docs` (Lineage DAG):** `TBD`
- **Tableau Public Workbook:** `TBD`
- **2-Minute Walkthrough Video:** `TBD`
- **Case Study Article (`johnserra.com`):** `TBD`

## Measured Metrics *(populate after Week 1 & Week 2 runs)*

| Metric | Before (Naive / Unoptimized) | After (Reconciled / Partitioned) | Delta |
|---|---:|---:|---:|
| List tuition overstatement from installment fan-out | `$TBD` | `$0` | `-TBD%` |
| Duplicate webhook invoices caught | `TBD rows` | `0 in marts` | `100% caught` |
| Orphan refunds flagged by reason code | `TBD rows` | `100% isolated` | — |
| BigQuery bytes scanned (benchmark query) | `TBD MB` | `TBD MB` | `-TBD%` |
| Automated `dbt` tests passing | — | `TBD / TBD` | `100%` |

## Repo Layout

```text
edtech-reconciliation-mart/
├── README.md           # Project one-pager (portfolio landing page)
├── PROJECT_SPEC.md     # Data schemas, 4 injected defects, dbt & Tableau design spec
├── CHECKLIST.md        # Day 1–14 build checklist & setup commands
├── POSTMORTEM.md       # Architecture trade-offs & lessons learned template
├── scripts/            # Synthetic data generator, BigQuery loader, mart CSV exporter
├── dbt_project/        # dbt Core models, tests, macros, docs
├── tableau/            # Tableau Public workbook notes, calculated fields, LOD specs
└── docs/               # Benchmark SQL queries, screenshots, walkthrough script
```

## Next Step

The hand-calculated fixture follows one $1,000 enrollment with two payments. Joining tuition to both payments reports $2,000 of list tuition. The billing ledger records $500 of January cash and $335 of February cash, including a $15 orphan refund. [Fixture inputs and expected monthly rows](./dbt_project/seeds/)

Start at **Day 1** in [CHECKLIST.md](./CHECKLIST.md) and review the exact table schemas and defect specs in [PROJECT_SPEC.md](./PROJECT_SPEC.md).
