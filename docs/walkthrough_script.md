# 2-Minute Portfolio Walkthrough Script

**Target Duration:** `2:00` total (`0:30` Tableau Reconciliation -> `0:45` Hosted `dbt docs` Lineage DAG -> `0:45` Singular `dbt` Reconciliation Tests & BigQuery Benchmark).

---

## Scene 1 (`0:00 – 0:30`): Tableau Reconciliation & Data Quality Monitor Tab

- **Screen:** Open **Tab 2 — Reconciliation & Data Quality Monitor** (with Tab 1 previewed briefly or linked via tabs) and keep `data/exports/latest/dbt_run_summary.csv` visible if needed.
- **Narration:**
  > "This project reconciles multi-system EdTech data across an LMS, a billing webhook stream, and a CRM. Most dashboards break when teams join enrollments straight to installment payments: in this 90,000-enrollment dataset, a naive join reports **$178.26M** of list tuition—an **+$58.12M (+48.38%) overstatement** over true grain-safe tuition of **$120.14M**.
  > On this reconciliation tab, every dollar bridges cleanly from **$120.14M** list tuition through discounts (**-$2.11M**), unpaid balance changes (**-$6.03M**), refunds (**-$3.85M**), and chargebacks (**-$0.37M**) to **$107.78M** net cash with **$0.00** residual. Meanwhile, **7,496 duplicate webhook deliveries** are deduplicated, **93 orphan refunds (-$4,575)** are isolated into `Unassigned`, and our CI card confirms **142 out of 142 automated `dbt` tests** passed in GitHub Actions."

---

## Scene 2 (`0:30 – 1:15`): Hosted `dbt docs` Lineage DAG

- **Screen:** Switch to `https://johnserra.github.io/edtech-reconciliation-mart/`, open the full **Lineage Graph** (`fct_revenue_reconciliation` selected so upstream nodes highlight), and click through `stg_billing_invoices`, `int_enrollment_revenue_bridge`, and `fct_enrollments`.
- **Narration:**
  > "Every push to `main` runs end-to-end tests in GitHub Actions against an isolated temporary BigQuery dataset plus live warehouse tests, then deploys static `dbt docs` to GitHub Pages.
  > Following the DAG left-to-right shows the Grain-First pattern: `stg_billing_invoices` deduplicates retries using earliest webhook receipt while tracking excess deliveries; `int_billing_events_attributed` separates matched events from orphan refunds before `int_enrollment_revenue_bridge` collapses matched billing to one row per enrollment; and `fct_enrollments` lands as a date-partitioned, clustered star-schema table alongside monthly `fct_revenue_reconciliation`."

---

## Scene 3 (`1:15 – 2:00`): Singular `dbt` Reconciliation Tests & BigQuery Benchmark

- **Screen:** Show [assert_consistent_webhook_payloads.sql](../dbt_project/tests/assert_consistent_webhook_payloads.sql) alongside `dbt_project/tests/` reconciliation tests + [bigquery_benchmark_results.json](bigquery_benchmark_results.json) (and GitHub Actions run `47110283129` if helpful).
- **Narration:**
  > "Testing goes well beyond `unique` and `not_null`. Before staging deduplicates a single row, `assert_consistent_webhook_payloads` compares normalized raw deliveries across all seven payload columns so silent replay mutations fail the build. Additional singular tests verify integer-exact tuition-to-cash bridges, LMS ties, and an isolated negative-validation suite that injects broken mutations into temporary BigQuery datasets to prove failures are caught.
  > Finally, running the cache-disabled BigQuery benchmark on Q3 2025 data dropped bytes scanned from **6.19 MB** on an unpartitioned baseline down to **778 KB** on partitioned and clustered `fct_enrollments`—an **87.43% reduction**."
