# 2-Week Build Checklist (80/20 Plan)

## Week 1 — MVP with Core Metrics (`BigQuery` + `dbt Core`)

### Days 1–2: Environment, BigQuery & Synthetic Data
- [x] Initialize git repo in `/home/johnserra/Projects/edtech-reconciliation-mart` and create public GitHub repository
- [x] Create Google Cloud project + BigQuery dataset (`raw_edtech` and `analytics_edtech`)
- [x] Decide BigQuery mode: card-free Sandbox vs. Free Tier with `$1` billing budget alert (see `PROJECT_SPEC.md` §5)
- [x] Create Python virtual environment (`uv venv` or `python3 -m venv .venv`) and install `dbt-bigquery`, `google-cloud-bigquery`, `pandas`, `numpy`, `pyarrow`
- [x] Add hand-calculated LMS, billing, CRM and monthly expected-result seeds.
- [x] Configure a fixture target that maps the three source tables to the checked-in seeds.

### Days 3–5: `dbt` Star Schema & BigQuery Optimization
- [x] Initialize `dbt_project/` (`dbt init` / `profiles.yml` outside repo + `packages.yml` with `dbt-labs/dbt_utils`)
- [x] Build staging models (`stg_lms_enrollments`, `stg_billing_invoices`, `stg_crm_leads`)
- [x] Build grain-safe intermediate models (`int_enrollment_revenue_bridge`, `int_orphan_billing_events`)
- [x] Build marts (`dim_students`, `dim_courses`, `fct_enrollments`, `fct_revenue_reconciliation`, `fct_lead_conversion`)
- [x] Build on the fixture target and compare complete monthly rows, event identities, current active count, and lead cohorts with the fixture expectations in the spec.
- [x] After fixture checks pass, implement the seeded generator and loader, write `docs/injected_defects_manifest.json`, load the three raw tables and rebuild against them.
- [x] Run `docs/bigquery_benchmark.sql` (query cache OFF) comparing unpartitioned vs. partitioned/clustered `fct_enrollments` and record exact bytes scanned

### Days 6–7: `dbt` Tests, CI & Hosted Lineage Docs
- [x] Add `schema.yml` tests (`unique`, `not_null`, `relationships`, `accepted_values`) + model/column descriptions
- [x] Add the grain, ledger and tuition-bridge reconciliation tests in `dbt_project/tests/` and verify `dbt build` passes 100%
- [x] Verify reconciliation totals match `docs/injected_defects_manifest.json`
- [x] Add GitHub Actions workflow (`.github/workflows/dbt_ci.yml`) to run `dbt parse` / `dbt test` (or `dbt build`) and publish `dbt docs` to GitHub Pages

---

## Week 2 — Tableau Public + Polish + Interview Pack

### Days 8–10: Mart Export & Tableau Public Workbook
- [x] Write `scripts/export_marts_for_tableau.py` (exports `dim_students`, `dim_courses`, `fct_enrollments`, `fct_revenue_reconciliation` including retry counts, `fct_lead_conversion`, and `dbt` test summary CSVs)
- [x] Build **Tab 1 — Executive EdTech Health** in Tableau Public (KPI cards, metric-selector parameter, channel conversion, `FIXED` LOD LTV chart)
- [x] Build **Tab 2 — Reconciliation & Data Quality Monitor** (list tuition fan-out comparison, tuition-to-cash bridge, orphan and cutoff diagnostics, `dbt` test pass summary)
- [x] Publish live workbook to Tableau Public and verify desktop + mobile readability ([live workbook](https://public.tableau.com/app/profile/john.serra1533/viz/EdTechRevenueLifecycleReconciliationMart/Dashboard1))

### Days 11–12: One-Pager & Companion Article
- [x] Update `README.md` with real measured metrics, screenshots, live Tableau Public link, and hosted `dbt docs` URL
- [ ] Publish companion walkthrough article on `johnserra.com` linking the GitHub repo, `dbt docs` DAG, and live Tableau dashboard

### Days 13–14: Walkthrough, Postmortem & Career-Ops Integration
- [ ] Record a 2-minute walkthrough video (25s Tableau Reconciliation tab → 40s `dbt docs` lineage DAG → 55s singular `dbt` tests, BigQuery bytes-processed benchmark, and production close)
- [x] Complete `POSTMORTEM.md` with honest trade-offs and lessons learned
- [ ] Return to `career-ops` and run `/career-ops add` with the live URLs and verified metrics to update `cv.md` and `article-digest.md`
