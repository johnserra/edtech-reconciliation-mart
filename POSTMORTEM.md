# Postmortem — EdTech Learner & Revenue Reconciliation Mart

> Complete during Days 13–14 after `dbt build`, BigQuery benchmarks, and Tableau Public publishing are live.

## 1. What Worked Well
- **Grain-first intermediate bridge (`int_enrollment_revenue_bridge`):** *(Document exact `$` list tuition overstatement from joining enrollments to individual payments.)*
- **Automated `dbt` reconciliation tests:** *(Document how many tests ran, what defects they caught, and how CI guarded regressions.)*
- **BigQuery partitioning & clustering:** *(Record exact bytes scanned before vs. after with cache disabled.)*

## 2. What Didn't Work / Real Constraints Encountered
- **Tableau Public live BigQuery connector limitation:** Free Tableau Public does not support direct live BigQuery connections; mitigated via `scripts/export_marts_for_tableau.py` exporting reconciled marts to clean CSVs/Google Sheets.
- **BigQuery Sandbox vs. Free Tier DML rules:** *(Record whether you stayed in Sandbox with `table`/`insert_overwrite` or enabled Free Tier with a $1 budget alert for `incremental` `merge`.)*
- **Other surprises during build:** *(Document any SQL dialect quirks, Tableau LOD edge cases, or CI auth issues and how you resolved them.)*

## 3. What I Would Change in Production
- Replace local/CI CSV export with a live Enterprise Tableau / Looker connection directly on BigQuery marts + BigQuery BI Engine.
- Orchestrate daily runs and source-freshness alerts with `dbt Cloud` or `Cloud Composer` (Airflow) + Slack alerts on singular reconciliation test failures.
- Add `dbt` model contracts (`contract: { enforced: true }`) and SCD Type 2 `dbt snapshot` tracking for enrollment status changes over time.
