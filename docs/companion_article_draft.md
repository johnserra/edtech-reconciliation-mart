---
title: "How an Installment Join Overstated Tuition by $58.12 Million"
post_type: Portfolio case study (companion to 2-minute walkthrough video)
status: drafting
target_destination: https://johnserra.com/projects/edtech-reconciliation-mart
companion_script: docs/walkthrough_script.md
draft_version: v02
draft_date: 2026-12-04
---

# Companion Walkthrough Article — EdTech Reconciliation Mart

## 1. Positioning

- **Reader:** hiring managers, analytics engineering leads, and BI practitioners who click through from the CV, GitHub, or the video.
- **Job of the article:** let a reader who watched the 2-minute video (or skipped it) verify each claim in a few minutes, with one link per artifact.
- **Structure rule:** the three middle sections mirror the three video scenes in the same order and use the same figures and model names. The article carries the detail (bridge components, test thresholds, benchmark bytes) that the narration leaves to the screen. See `docs/walkthrough_script.md`.

## 2. Draft & Publication Workspace

```markdown
# How an Installment Join Overstated Tuition by $58.12 Million

Join an enrollment to its payments, and an enrollment paid in two installments counts its list tuition twice. In this synthetic dataset of 90,000 enrollments, that join reports $178.26 million of list tuition. The true figure is $120.14 million, an overstatement of $58.12 million, or 48.38%. I built a dbt and BigQuery mart that avoids the double count, reconciles list tuition to net cash, and tests the result on every push to main.

The 2-minute walkthrough video below follows the same three stops as this article: the Tableau reconciliation tab, the dbt lineage graph, and the tests and benchmark behind them.

**Explore the project:**

- **GitHub repository:** [johnserra/edtech-reconciliation-mart](https://github.com/johnserra/edtech-reconciliation-mart)
- **dbt docs and lineage graph:** [johnserra.github.io/edtech-reconciliation-mart](https://johnserra.github.io/edtech-reconciliation-mart/)
- **Tableau Public dashboards:** [Executive EdTech Health](https://public.tableau.com/app/profile/john.serra1533/viz/EdTechRevenueLifecycleReconciliationMart/Dashboard1) and [Reconciliation & Data Quality Monitor](https://public.tableau.com/app/profile/john.serra1533/viz/EdTechRevenueLifecycleReconciliationMart/Dashboard2)

## The Problem: Enrollments and Billing Don't Line Up Row for Row

Business numbers often fall out of sync across systems. In this project, the learning management system (LMS) records one row per enrollment, with its list tuition. The billing system records one row per event: invoices, payments, discounts, refunds, and chargebacks. A third system, the CRM, supplies the lead and conversion data behind the acquisition metrics.

The data is synthetic. A seeded Python generator creates 504,822 rows across the three systems and plants four known defects, so every fix can be checked against a known answer:

- **Installment fan-out:** 31,622 of the 90,000 enrollments (35.14%) pay in two or three installments. Joining tuition to payments repeats it once per payment.
- **Duplicate webhook deliveries:** the billing feed delivers 7,496 events more than once, out of 299,822 raw rows.
- **Orphan refunds:** 93 refunds, totaling -$4,575, can't be matched to an LMS enrollment. 47 have no enrollment ID, and 46 point to an ID the LMS doesn't have.
- **Month-boundary time zone drift:** 400 of 12,741 enrollments near a month boundary land in a different month in local time (Istanbul and New York) than in UTC.

## Stop 1: The Reconciliation Tab in Tableau

The Reconciliation & Data Quality Monitor tab answers one question: does every dollar of list tuition end up somewhere you can name?

The bridge starts from list tuition and adds four signed adjustments. Discounts, refunds, and chargebacks are already negative. Unpaid tuition increased by $6.03 million, so it lowers cash by the same amount:

**Net Cash = List Tuition + Discounts − Increase in Unpaid Tuition + Refunds + Chargebacks**

- **List tuition:** $120.14 million
- **Discounts:** -$2.11 million
- **Cash impact of increased unpaid tuition:** -$6.03 million
- **Refunds:** -$3.85 million
- **Chargebacks:** -$0.37 million
- **Net cash:** $107.78 million

Add the six lines, and you get net cash. In the exported data, the residual is exactly $0.00 in all 127 month-and-track rows. That shows the bridge steps account for all the cash in the billing ledger. It doesn't show that the synthetic data behaves like any specific real billing system.

The same tab tracks the other defects:

- **Duplicate deliveries:** the 7,496 extra webhook deliveries are removed before they reach the marts, and the count stays visible per month.
- **Orphan refunds:** the 93 refunds land in an `Unassigned` bucket flagged `action_required` instead of disappearing into a track total.
- **Test status:** a card shows the latest GitHub Actions result, 142 of 142 dbt tests passing.

![Tableau Reconciliation & Data Quality Monitor tab](images/tableau_tab2_reconciliation_monitor.png)

The first tab, Executive EdTech Health, uses the same reconciled marts for the numbers a leadership team asks for first: 27,563 active enrollments, a 53.55% completion rate, student lifetime value by track, and blended acquisition cost from the CRM.

## Stop 2: The Lineage Graph in dbt Docs

Every push to `main` runs two layers of checks in GitHub Actions. First, dbt builds the whole project against small hand-calculated fixtures in a temporary, isolated BigQuery dataset. Then it runs the full test suite against the live warehouse marts. The workflow also publishes the dbt docs site to GitHub Pages.

Reading the lineage graph from left to right, billing data passes through two shared steps and then forks:

- **`stg_billing_invoices`:** keeps the earliest delivery of each webhook event and counts the extra deliveries, so retries are removed without hiding how many there were.
- **`int_billing_events_attributed`:** marks each event as matched to an LMS enrollment or orphaned, and records the reason for each orphan.

From there, each branch keeps the grain its output needs:

- **Lifetime branch:** `int_enrollment_revenue_bridge` rolls matched events up to one row per enrollment. `fct_enrollments` joins that row to the LMS enrollment, so each enrollment's tuition is counted once next to its lifetime cash. This is the step that removes the $58.12 million fan-out.
- **Monthly branch:** `fct_revenue_reconciliation` keeps billing at event grain until it totals events by event month and course track. Orphan refunds stay in the totals here, in the `Unassigned` bucket, so the monthly bridge still ties to the full ledger.

`fct_enrollments` is also partitioned by enrollment date and clustered by course track and cohort, which matters for the benchmark below.

## Stop 3: Singular Tests and the BigQuery Benchmark

The project goes well past the standard `unique` and `not_null` checks. The test I would point to first is `assert_consistent_webhook_payloads`. Before staging removes a single duplicate, it compares every repeated delivery of the same event across seven payload fields: enrollment, student, event type, installment number, amount, currency, and timestamp. If a retry arrives with a changed amount or a different enrollment, the build fails. Without that check, deduplication could quietly keep the wrong version of an event.

Other singular tests check that:

- the tuition-to-cash bridge misses by no more than $0.01 in any month and track,
- monthly cash ties to the deduplicated billing ledger,
- LMS tuition ties to the reconciliation table, and
- staging keeps every distinct billing event while it drops retries.

The bridge test allows one cent of tolerance. The current data does better and closes at exactly zero, but the test guarantees the cent, not the zero.

A test can pass because it checks the wrong thing, so a separate suite checks the tests. It loads the fixtures into a temporary BigQuery dataset and runs eight cases. The clean fixture passed. Each of seven data mutations triggered the expected dbt failures.

The last check is the BigQuery benchmark. With the query cache turned off, the same Q3 2025 query for two course tracks processed:

| Table | Bytes processed |
| --- | --- |
| Unpartitioned copy of `fct_enrollments` | 6,192,138 (5.91 MiB) |
| Partitioned and clustered `fct_enrollments` | 778,136 (0.74 MiB) |
| Reduction | 87.43% |

The comparison measures partitioning and clustering together, so it doesn't show how much each one contributes. At this table size, both queries billed BigQuery's 10 MiB minimum, so the benchmark doesn't show a cost saving yet, and it doesn't predict one.

## What I Would Change in Production

- **Live connection:** replace the CSV and Excel exports with a live Tableau Cloud or Looker connection to the BigQuery marts.
- **History:** add dbt snapshots so status changes, such as active to refunded, keep their history instead of being overwritten.
- **Scheduling and alerts:** run ingestion and dbt on a scheduler, add source freshness checks, and alert the team when any reconciliation row is flagged `action_required`.

## Reproduce It Yourself

The [README](https://github.com/johnserra/edtech-reconciliation-mart#reproduce-end-to-end) walks through the full run: create the BigQuery datasets, generate the seeded data, load it in one transaction, build and test the marts, run the benchmark, and export the Tableau files. The [postmortem](https://github.com/johnserra/edtech-reconciliation-mart/blob/main/POSTMORTEM.md) covers the trade-offs and surprises along the way.
```

## 3. Editorial Notes (Not for Publication)

### Video ↔ article alignment

| Video scene | Article section | Shared figures and names |
| --- | --- | --- |
| Scene 1 (0:00–0:30) Tableau Tab 2 | Opening + Stop 1 | 2–3 installments repeat tuition, 90,000 enrollments, $58M ($58.12M), $120M list ($120.14M), nearly $108M cash ($107.78M), 93 unassigned refunds. Bridge components are on screen and in the article, not in the narration. |
| Scene 2 (0:30–1:15) dbt docs DAG | Stop 2 | push to `main`, fixture build in temporary dataset + live tests, Pages; `stg_billing_invoices` → `int_billing_events_attributed` → fork: `int_enrollment_revenue_bridge` → `fct_enrollments` / `fct_revenue_reconciliation` |
| Scene 3 (1:15–2:00) tests + benchmark | Stop 3 | `assert_consistent_webhook_payloads` (7 payload fields), $0.01 tolerance vs observed $0.00, clean fixture + 7 mutations, 87.43% fewer bytes processed (article adds 5.91 → 0.74 MiB) |

### Review changes applied in v02 (2026-12-04)

1. **Opening and title:** open with the concrete double count. The CRM is described as the source of acquisition metrics, not a revenue system. Title "How an Installment Join Overstated Tuition by $58.12 Million" confirmed by John (2026-12-04).
2. **Active metric:** "27,563 active learners" is now "27,563 active enrollments" (`is_current_active`). The export shows 20,964 distinct students with an active enrollment.
3. **Bridge signs:** the equation now matches the dbt test formula (`list + discount − unpaid_change + refund + chargeback`). The unpaid line is relabeled "Cash impact of increased unpaid tuition", so the six displayed lines add up.
4. **Lineage fork:** Stop 2 and Scene 2 now show both branches from `int_billing_events_attributed`. Scene 2's screen direction uses the `+int_billing_events_attributed+` selector.
5. **Guarantee vs. observation:** the bridge test tolerance is $0.01 (`assert_tuition_bridge_reconciles_to_cash.sql`), and the observed residual is $0.00. The negative suite is described as 1 clean baseline + 7 data mutations (`verify_negative_validation_cases.py`). CI scope is narrowed to pushes to `main` (the workflow also runs on same-repo PRs into `main`).
6. **Scene 1 cut:** narration replaced with the reviewer's 60-word version (was 111 words).
7. **Benchmark:** MiB units, "bytes processed", and no claims about individual contributions or future savings. Scene 3 narration uses only 87.43%.
8. **Orphans:** 47 with no enrollment ID + 46 with an unknown ID, verified against `data/raw/` after deduplication.
9. **Screenshot path:** `images/tableau_tab2_reconciliation_monitor.png` for the repo draft. Use the uploaded media URL in WordPress.

### Follow-ups outside these two files

- **Done (2026-12-04):** README and POSTMORTEM now use MiB and "bytes processed", carry the combined-effect and 10 MiB billing caveat, describe the negative suite as 1 clean baseline + 7 mutations, and the README says "active enrollments (27,563, held by 20,964 distinct students)".
- **Tableau Tab 1 label:** check whether the KPI card says "learners". If it does, rename it before recording or publishing.

### Verified figures (2026-12-04)

- Bridge sums from `data/exports/latest/fct_revenue_reconciliation.csv` (127 rows): list 120,137,150; discount -2,110,216; unpaid change +6,030,219; refund -3,852,582; chargeback -366,140; net cash 107,777,993.87; residual 0 in every row; orphans 93 / -4,575; excess deliveries 7,496.
- Installments: `fct_enrollments.payment_event_count` is 0–3 per enrollment (2: 19,677; 3: 11,945). The naive join in `fct_revenue_reconciliation.sql` joins LMS to `payment` events.
- Tests: `dbt_run_summary.csv` shows 140 data + 2 unit = 142/142 passed (GitHub Actions run 47120328646).
- Benchmark: `docs/bigquery_benchmark_results.json`; both jobs `total_bytes_billed` = 10,485,760 (10 MiB).
- CI: `.github/workflows/dbt_ci.yml` triggers on push to `main`, PRs into `main`, and `workflow_dispatch`.

### Attribution and voice

- First-person statements describe John's own public project (the repo is the evidence). The one experience-style line, "Business numbers often fall out of sync across systems.", uses the approved `EXP-RECONCILIATION-01` phrasing.
- The data is labeled synthetic in plain language. No client or employer details. Istanbul is named only as a time zone in synthetic data.

### Staging checklist

- **Destination:** WordPress Project post at `/projects/edtech-reconciliation-mart` (confirmed by John 2026-12-04), following the Epic #106 precedent.
- **Suggested excerpt:** "Joining tuition to installment payments counted it up to three times and overstated it by 48.38%. Here is how a dbt and BigQuery mart reconciles every dollar to net cash, with the tests and benchmark behind it."
- **Video embed:** insert directly under the "The 2-minute walkthrough video below…" paragraph. Publish the article only after the video is live. Otherwise cut that paragraph.
- **Images:** upload `docs/images/tableau_tab2_reconciliation_monitor.png` (Stop 1). Optional: `tableau_tab1_executive_health.png` after the Tab 1 paragraph.
- **After publishing:** update the README "Live Artifacts" lines for the video and article, and check off the CHECKLIST item.

### X post angles (main post link-free, link in first reply)

1. "Join an enrollment to its payments, and an enrollment paid in three installments counts its tuition three times. Across 90,000 enrollments, that overstated tuition by $58 million, or 48%. The fix: roll billing up to one row per enrollment before that join."
2. "Deduplicating webhook retries can keep the wrong copy of an event. Before my dbt staging model drops a single duplicate, a test compares all seven payload fields across every retry. If a retry changed the amount, the build fails."
