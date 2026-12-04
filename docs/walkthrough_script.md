# 2-Minute Portfolio Walkthrough Script

**Target Duration:** `2:00` total (`0:30` Tableau Reconciliation -> `0:45` Hosted `dbt docs` Lineage DAG -> `0:45` Singular `dbt` Reconciliation Tests & BigQuery Benchmark).

**Pace:** about 150 spoken words per minute, so roughly 60–75 words for Scene 1 and 100–110 words each for Scenes 2 and 3. Let the screen carry the individual figures, and leave viewers time to find the number you're pointing at.

---

## Scene 1 (`0:00 – 0:30`): Tableau Reconciliation & Data Quality Monitor Tab

- **Screen:** Open **Tab 2 — Reconciliation & Data Quality Monitor**. Point to the fan-out comparison first, then the bridge from list tuition to net cash, then the orphan refunds in `Unassigned`. The bridge components stay on screen; the narration doesn't read them out.
- **Narration:**
  > "In this synthetic dataset, one enrollment can have three installment payments. Join tuition to those payments, and you count it three times. Across 90,000 enrollments, that adds $58 million. The dashboard shows how $120 million in list tuition reconciles to nearly $108 million in cash, including 93 refunds we couldn't assign to an enrollment."

---

## Scene 2 (`0:30 – 1:15`): Hosted `dbt docs` Lineage DAG

- **Screen:** Switch to `https://johnserra.github.io/edtech-reconciliation-mart/` and open the **Lineage Graph** with the selector `+int_billing_events_attributed+`, so both downstream branches highlight. Trace the fork: `int_billing_events_attributed` → `int_enrollment_revenue_bridge` → `fct_enrollments` (lifetime, enrollment grain), and `int_billing_events_attributed` → `fct_revenue_reconciliation` (event grain rolled up by month and track, orphans included). Don't select only the upstream graph of `fct_revenue_reconciliation`, because it won't highlight the lifetime bridge or `fct_enrollments`.
- **Narration:**
  > "Every push to main runs two layers of checks in GitHub Actions: a full build against hand-calculated fixtures in a temporary BigQuery dataset, then the test suite against the live marts. Then it publishes these docs.
  > Staging keeps the first delivery of each webhook event and counts the retries. The attribution model separates matched events from orphans. Then the graph forks. One branch rolls matched events up to one row per enrollment for lifetime cash in `fct_enrollments`. The other keeps every event, orphans included, and totals them by month and track in `fct_revenue_reconciliation`."

---

## Scene 3 (`1:15 – 2:00`): Singular `dbt` Reconciliation Tests & BigQuery Benchmark

- **Screen:** Show [assert_consistent_webhook_payloads.sql](../dbt_project/tests/assert_consistent_webhook_payloads.sql), then [assert_tuition_bridge_reconciles_to_cash.sql](../dbt_project/tests/assert_tuition_bridge_reconciles_to_cash.sql) (the `> numeric '0.01'` line), then [bigquery_benchmark_results.json](bigquery_benchmark_results.json). Optionally show GitHub Actions run `47120328646`, or the latest run on `main` when you record.
- **Narration:**
  > "The tests go well beyond unique and not null. Before staging drops a single duplicate, this test compares every retry of the same event across seven payload fields. If a retry changed the amount or the enrollment, the build fails. The bridge test fails if any month and track misses by more than one cent; the current data closes at exactly zero. A separate suite tests the tests: the clean fixture passes, and each of seven data mutations triggers the expected failures.
  > Finally, with the query cache off, partitioning and clustering cut bytes processed for this query by 87.43%."
