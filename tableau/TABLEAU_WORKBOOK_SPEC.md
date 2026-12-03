# Tableau Public Workbook Specification

Because free **Tableau Public** connects to flat file extracts (`.csv` / `.xlsx`) or Google Sheets rather than direct live BigQuery connections, run [export_marts_for_tableau.py](../scripts/export_marts_for_tableau.py) after GitHub Actions CI passes on `main` to publish verified, CI-provenanced CSVs **and** a unified schema-typed 6-sheet Excel workbook (`edtech_reconciliation_tableau.xlsx`) under `data/exports/latest/`:

```bash
PYTHONPATH=scripts .venv/bin/python scripts/export_marts_for_tableau.py --fetch-latest-ci
```

To pin a specific successful `main` (`push` or `workflow_dispatch`) workflow run instead of auto-selecting the latest, pass `--github-run-id <run_id>` (and `--github-repo OWNER/REPO` when fetching CI artifacts from a fork). For pre-CI local development exports before Actions artifacts exist, pass `--allow-local-dbt-run` (which records `run_source = "local"` and leaves `github_run_id` and `last_ci_run_*` blank so local runs never spoof CI dates). To repackage an existing verified export directory standalone, run:

```bash
PYTHONPATH=scripts .venv/bin/python scripts/xlsx_exporter.py \
  --export-dir data/exports/latest \
  --output /tmp/edtech_reconciliation_tableau.xlsx
```

---

## 1. Data Sources & Logical Layer Relationships

Upload `data/exports/latest/edtech_reconciliation_tableau.xlsx` directly into **Tableau Public Web Authoring** (`https://public.tableau.com` -> **Create a Viz** via single drag-and-drop), or connect to the six individual CSVs in `data/exports/latest/`:

1. **Enrollment Star Model (Multi-table Logical Data Source: `EdTech_Enrollments_Star`)**
   - Base table: `fct_enrollments.csv` (`90,000` rows — grain: 1 row per `enrollment_id`)
   - Relationship 1: `fct_enrollments.student_sk = dim_students.student_sk` (`Many-to-One`, referential integrity verified before export)
   - Relationship 2: `fct_enrollments.course_sk = dim_courses.course_sk` (`Many-to-One`, referential integrity verified before export)
2. **Monthly Reconciliation Mart (Standalone Data Source: `fct_revenue_reconciliation.csv`)**
   - `127` rows — grain: 1 row per `(reconciliation_month_utc, course_track)`, including `'Unassigned'` for orphan refunds.
3. **CRM Channel Funnel Mart (Standalone Data Source: `fct_lead_conversion.csv`)**
   - `120` rows — grain: 1 row per `(lead_created_month_utc, acquisition_channel)`, including unconverted leads.
4. **Data Quality & CI Metadata Card (Standalone Data Source: `dbt_run_summary.csv`)**
   - `1` row — `run_source`, `github_run_id`, `github_sha`, `dbt_invocation_id`, `dbt_version`, `dbt_command`, `target_name`, `dbt_run_generated_at_utc`, `last_ci_run_at_utc`, `last_ci_run_date_utc`, model counts, test counts (`142 / 142`), and `test_pass_rate` (`1.000000`).

---

## 2. Tab 1 — Executive EdTech Health

**Target KPI Baseline (seeded full dataset in `analytics_edtech`):**
- Total Enrollments: `90,000` (`40,700` distinct enrolled students; `40,713` total `dim_students`)
- Current Active Enrollments (`enrollment_status = 'active'`): `27,563` (`30.63%`)
- Completed Enrollments (`enrollment_status = 'completed'`): `48,195` (`53.55%` completion rate)
- Total Net Cash Collected (including `-$4,575.00` orphan refunds): `$107,777,993.87` (`$107,782,568.87` matched + `-$4,575.00` orphan)
- CRM Funnel: `115,000` total leads -> `28,205` converted leads (`24.53%`), `26,862` newly acquired students, `$5,140,441.31` acquisition spend -> `$191.36` blended CAC.

### Parameters & Calculated Fields

All division expressions use Tableau's native `IF <denom> <> 0 THEN <num> / <denom> END` conditional syntax so a zero denominator evaluates to `Null` without unsupported SQL helpers.

1. **Interactive Metric Selector Parameter (`[p_Executive_Metric]`):**
   - String List: `"New Enrollments"`, `"Completed Enrollments"`, `"Matched Lifetime Cash"`
   - Note: `New Enrollments` trends by UTC **enrollment month** (`fct_enrollments.enrolled_month_utc`), whereas total `Net Cash Collected` trends by UTC **billing event month** (`fct_revenue_reconciliation.reconciliation_month_utc`) as required by `PROJECT_SPEC.md` §6. Keep dual aligned trend sheets so each metric plots against its exact semantic date axis.
   - `[c_Selected_Enrollment_Cohort_Metric]`: `CASE [p_Executive_Metric] WHEN "New Enrollments" THEN COUNT([enrollment_id]) WHEN "Completed Enrollments" THEN SUM(IIF([is_completed], 1, 0)) WHEN "Matched Lifetime Cash" THEN SUM([lifetime_net_cash_usd]) END`
2. **KPI Calculations (`fct_enrollments.csv` / `fct_revenue_reconciliation.csv`):**
   - `[c_Current_Active_Enrollments]`: `SUM(IIF([is_current_active], 1, 0))`
   - `[c_Completion_Rate]`: `IF COUNT([enrollment_id]) <> 0 THEN SUM(IIF([is_completed], 1, 0)) / COUNT([enrollment_id]) END`
   - `[c_Total_Net_Cash_USD]`: `SUM([net_cash_usd])` *(from `fct_revenue_reconciliation.csv` so orphan refunds are included)*
3. **Student-Level `FIXED` LOD LTV Expressions (`fct_enrollments.csv` + `dim_students.csv`):**
   - `[c_Student_Track_LTV_LOD]`: `{ FIXED [student_id], [course_track] : SUM([lifetime_net_cash_usd]) }`
   - `[c_Mean_Track_Collections_Per_Student_USD]`: `IF COUNTD([student_id]) <> 0 THEN SUM([lifetime_net_cash_usd]) / COUNTD([student_id]) END` *(avoids over-weighting multi-enrollment students in track averages)*
   - `[c_Student_Academy_LTV_LOD]`: `{ FIXED [student_id] : SUM([lifetime_net_cash_usd]) }` *(used for cross-academy student LTV tier segmentation)*
4. **CRM Channel Funnel & Blended CAC (`fct_lead_conversion.csv` — Non-Additive Ratios):**
   - `[c_Lead_Conversion_Rate]`: `IF SUM([lead_count]) <> 0 THEN SUM([converted_lead_count]) / SUM([lead_count]) END`
   - `[c_Blended_CAC_USD]`: `IF SUM([newly_acquired_student_count]) <> 0 THEN SUM([total_acquisition_cost_usd]) / SUM([newly_acquired_student_count]) END`

---

## 3. Tab 2 — Reconciliation & Data Quality Monitor

Built from `fct_revenue_reconciliation.csv` and `dbt_run_summary.csv`.

**Target Reconciliation Totals (`analytics_edtech`):**
- Naive Joined List Tuition (`SUM([naive_join_tuition_usd])`): `$178,257,200.00`
- Grain-Safe List Tuition (`SUM([list_tuition_usd])`): `$120,137,150.00`
- **Tuition Overstatement from Installment Fan-Out**: `+$58,120,050.00` (`+48.38%`)
- **Tuition-to-Net-Cash Bridge Components:**
  - List Tuition: `+$120,137,150.00`
  - Signed Discounts: `-$2,110,215.75`
  - Unpaid Tuition Change (`-SUM([unpaid_change_usd])`): `-$6,030,218.61`
  - Signed Refunds (includes `93` orphan refunds = `-$4,575.00` in `'Unassigned'`): `-$3,852,582.19`
  - Signed Chargebacks: `-$366,139.58`
  - **Net Cash Collected**: `$107,777,993.87` (`$0.00` bridge residual across all `127` month-track rows)
- **Webhook Retries & Timezone Diagnostics:**
  - Suppressed Excess Duplicate Deliveries (`SUM([excess_delivery_count])`): `7,496` rows
  - Net Local-vs-UTC Timezone Cutoff Shift (`SUM([local_minus_utc_tuition_usd])`): `$0.00` full-range net difference (`400` boundary-shifted enrollments reallocating tuition across adjacent month cutoffs)
- **`dbt` Quality Summary (`dbt_run_summary.csv`):**
  - `[passed_tests]` / `[total_tests]`: `142 / 142` (`100.00%` pass rate), plus `[github_run_id]`, `[last_ci_run_date_utc]`, and `[dbt_invocation_id]`.

### Calculated Fields (`fct_revenue_reconciliation.csv` / `dbt_run_summary.csv`)
- `[c_Fanout_Overstatement_USD]`: `SUM([naive_join_tuition_usd]) - SUM([list_tuition_usd])`
- `[c_Fanout_Overstatement_Pct]`: `IF SUM([list_tuition_usd]) <> 0 THEN [c_Fanout_Overstatement_USD] / SUM([list_tuition_usd]) END`
- `[c_Bridge_Unpaid_Impact_USD]`: `-SUM([unpaid_change_usd])`
- `[c_Orphan_Action_Required_Rows]`: `SUM(IIF([reconciliation_status] = "action_required", 1, 0))`
- `[c_Test_Pass_Rate_Formatted]`: `IF SUM([total_tests]) <> 0 THEN SUM([passed_tests]) / SUM([total_tests]) END`

---

## 4. Tableau Public Web Authoring Build & Publish Steps

1. Sign in to `https://public.tableau.com` and click **Create a Viz** to open Web Authoring.
2. Drag and drop `data/exports/latest/edtech_reconciliation_tableau.xlsx` (all 6 sheets, `130,971` rows total).
3. On the **Data Source** canvas (`EdTech_Enrollments_Star`), drag `fct_enrollments` first, relate `dim_students` on `student_sk = student_sk`, and relate `dim_courses` on `course_sk = course_sk`.
4. Add three separate data sources from the uploaded `.xlsx` so standalone grains never fan out: `fct_revenue_reconciliation`, `fct_lead_conversion`, and `dbt_run_summary`.
5. Create `[p_Executive_Metric]` and the 14 `[c_*]` calculated fields listed in Sections 2 and 3.
6. Build **Tab 1 — Executive EdTech Health** (KPI banner, dual aligned monthly trend sheets, channel conversion + blended CAC bar/scatter, student-level `FIXED` LOD track/academy LTV breakdown).
7. Build **Tab 2 — Reconciliation & Data Quality Monitor** (naive vs grain-safe tuition comparison, tuition-to-cash waterfall bridge with `'Unassigned'` orphans highlighted, suppressed retry count + timezone cutoff shift panel, and `dbt_run_summary` CI status card).
8. Preview both **Desktop** and **Phone** device layouts, click **Save to Tableau Public**, enable **Show Sheets as Tabs**, and copy the public share URL into `README.md` and `CHECKLIST.md`.
