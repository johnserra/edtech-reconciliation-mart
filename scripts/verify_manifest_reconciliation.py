"""Verify BigQuery mart tables in `analytics_edtech` match `docs/injected_defects_manifest.json`.

Performs exact, unrounded `Decimal` comparisons and rejects duplicate keys in both
warehouse query results and manifest records before comparing row values.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Callable, Iterable
from decimal import Decimal
from pathlib import Path
from typing import Any, TypeVar

from google.cloud import bigquery

from bq_utils import ANALYTICS_DATASET, DEFAULT_PROJECT, build_client

REPO_ROOT = Path(__file__).resolve().parent.parent
MANIFEST_PATH = REPO_ROOT / "docs" / "injected_defects_manifest.json"

T = TypeVar("T")
K = TypeVar("K")


def exact_decimal(val: Any) -> Decimal:
    """Convert a BigQuery NUMERIC, int, or decimal string to Decimal without rounding."""
    if val is None or isinstance(val, float):
        raise TypeError(
            f"Expected exact numeric value (Decimal, int, str), got {type(val).__name__}: {val!r}"
        )
    return val if isinstance(val, Decimal) else Decimal(str(val))


def index_unique(items: Iterable[T], key_fn: Callable[[T], K], label: str) -> dict[K, T]:
    """Index items by key and fail immediately if any duplicate key is observed."""
    indexed: dict[K, T] = {}
    for item in items:
        key = key_fn(item)
        if key in indexed:
            raise AssertionError(f"Duplicate key detected in {label}: {key!r}")
        indexed[key] = item
    return indexed


def verify_monthly_reconciliation(client: bigquery.Client, manifest: dict[str, Any]) -> None:
    """Assert 100% row-by-row exact equality on fct_revenue_reconciliation."""
    query = f"""
        select
            cast(reconciliation_month_utc as string) as reconciliation_month_utc,
            course_track,
            new_enrollments,
            naive_join_tuition_usd,
            list_tuition_usd,
            installment_fanout_overstatement_usd,
            discount_usd,
            unpaid_change_usd,
            refund_usd,
            chargeback_usd,
            net_cash_usd,
            local_minus_utc_tuition_usd,
            bridge_residual_usd,
            orphan_event_count,
            orphan_refund_usd,
            excess_delivery_count,
            reconciliation_status
        from `{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.fct_revenue_reconciliation`
        order by 1, 2
    """
    actual_rows = index_unique(
        client.query(query).result(),
        lambda row: (row.reconciliation_month_utc, row.course_track),
        "BigQuery fct_revenue_reconciliation",
    )
    expected_rows = index_unique(
        manifest["expected_monthly_reconciliation"],
        lambda item: (item["reconciliation_month_utc"], item["course_track"]),
        "manifest expected_monthly_reconciliation",
    )

    if set(actual_rows.keys()) != set(expected_rows.keys()):
        raise AssertionError(
            f"Monthly key mismatch: actual-expected={set(actual_rows) - set(expected_rows)}, "
            f"expected-actual={set(expected_rows) - set(actual_rows)}"
        )

    int_fields = ("new_enrollments", "orphan_event_count", "excess_delivery_count")
    dec_fields = (
        "naive_join_tuition_usd",
        "list_tuition_usd",
        "installment_fanout_overstatement_usd",
        "discount_usd",
        "unpaid_change_usd",
        "refund_usd",
        "chargeback_usd",
        "net_cash_usd",
        "local_minus_utc_tuition_usd",
        "bridge_residual_usd",
        "orphan_refund_usd",
    )

    for key, exp in expected_rows.items():
        act = actual_rows[key]
        for fld in int_fields:
            if int(getattr(act, fld)) != int(exp[fld]):
                raise AssertionError(f"{key} {fld}: actual={getattr(act, fld)}, expected={exp[fld]}")
        for fld in dec_fields:
            if exact_decimal(getattr(act, fld)) != exact_decimal(exp[fld]):
                raise AssertionError(f"{key} {fld}: actual={getattr(act, fld)}, expected={exp[fld]}")
        if act.reconciliation_status != exp["reconciliation_status"]:
            raise AssertionError(
                f"{key} status: actual={act.reconciliation_status}, expected={exp['reconciliation_status']}"
            )
    print(f"[PASS] fct_revenue_reconciliation: {len(expected_rows)} month-track rows match 100%")


def verify_lead_cohorts(client: bigquery.Client, manifest: dict[str, Any]) -> None:
    """Assert 100% row-by-row exact equality on fct_lead_conversion."""
    query = f"""
        select
            cast(lead_created_month_utc as string) as lead_created_month_utc,
            acquisition_channel,
            lead_count,
            converted_lead_count,
            newly_acquired_student_count,
            total_acquisition_cost_usd
        from `{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.fct_lead_conversion`
        order by 1, 2
    """
    actual_rows = index_unique(
        client.query(query).result(),
        lambda row: (row.lead_created_month_utc, row.acquisition_channel),
        "BigQuery fct_lead_conversion",
    )
    expected_rows = index_unique(
        manifest["expected_lead_cohorts"],
        lambda item: (item["lead_created_month_utc"], item["acquisition_channel"]),
        "manifest expected_lead_cohorts",
    )

    if set(actual_rows.keys()) != set(expected_rows.keys()):
        raise AssertionError("Lead cohort key set mismatch between BigQuery and manifest.")

    for key, exp in expected_rows.items():
        act = actual_rows[key]
        for fld in ("lead_count", "converted_lead_count", "newly_acquired_student_count"):
            if int(getattr(act, fld)) != int(exp[fld]):
                raise AssertionError(f"Lead {key} {fld}: actual={getattr(act, fld)}, expected={exp[fld]}")
        if exact_decimal(act.total_acquisition_cost_usd) != exact_decimal(exp["total_acquisition_cost_usd"]):
            raise AssertionError(
                f"Lead {key} cost: actual={act.total_acquisition_cost_usd}, expected={exp['total_acquisition_cost_usd']}"
            )
    print(f"[PASS] fct_lead_conversion: {len(expected_rows)} cohort rows match 100%")


def verify_orphans_and_retries(client: bigquery.Client, manifest: dict[str, Any]) -> None:
    """Assert int_orphan_billing_events and stg_billing_invoices retries match manifest."""
    orphan_q = f"""
        select
            invoice_event_id,
            orphan_reason_code,
            course_track,
            event_type,
            cast(event_month_utc as string) as event_month_utc,
            amount_usd
        from `{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.int_orphan_billing_events`
        order by invoice_event_id
    """
    actual_orphans = index_unique(
        client.query(orphan_q).result(),
        lambda row: row.invoice_event_id,
        "BigQuery int_orphan_billing_events",
    )
    expected_orphans = index_unique(
        manifest["orphan_events"],
        lambda item: item["invoice_event_id"],
        "manifest orphan_events",
    )
    if set(actual_orphans.keys()) != set(expected_orphans.keys()):
        raise AssertionError("Orphan event ID set mismatch between BigQuery and manifest.")
    for ev_id, exp in expected_orphans.items():
        act = actual_orphans[ev_id]
        if (
            act.orphan_reason_code != exp["orphan_reason_code"]
            or act.course_track != exp["course_track"]
            or act.event_type != exp["event_type"]
            or act.event_month_utc != exp["event_month_utc"]
            or exact_decimal(act.amount_usd) != exact_decimal(exp["amount_usd"])
        ):
            raise AssertionError(f"Orphan mismatch for {ev_id}: actual={act}, expected={exp}")
    print(f"[PASS] int_orphan_billing_events: {len(expected_orphans)} orphan refunds match 100%")

    retry_q = f"""
        select
            count(*) as distinct_events,
            sum(delivery_count) as raw_deliveries,
            sum(excess_delivery_count) as excess_deliveries
        from `{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.stg_billing_invoices`
    """
    row = next(iter(client.query(retry_q).result()))
    d1 = manifest["defect_summary"]["defect_1_duplicate_webhooks"]
    if (
        int(row.distinct_events) != int(d1["distinct_events"])
        or int(row.raw_deliveries) != int(d1["raw_deliveries"])
        or int(row.excess_deliveries) != int(d1["excess_delivery_count"])
    ):
        raise AssertionError(f"Billing retry totals mismatch: actual={dict(row)}, expected={d1}")

    retry_ids_q = f"""
        select invoice_event_id, excess_delivery_count
        from `{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.stg_billing_invoices`
        where excess_delivery_count > 0
        order by invoice_event_id
    """
    actual_retry_map = index_unique(
        client.query(retry_ids_q).result(),
        lambda r: r.invoice_event_id,
        "BigQuery retried invoice_event_id",
    )
    expected_retry_counts: dict[str, int] = {}
    for item in manifest["injected_webhook_retries"]:
        ev_id = item["invoice_event_id"]
        expected_retry_counts[ev_id] = expected_retry_counts.get(ev_id, 0) + 1

    if set(actual_retry_map.keys()) != set(expected_retry_counts.keys()):
        raise AssertionError("Replayed invoice_event_id set mismatch between staging and manifest.")
    for ev_id, exp_cnt in expected_retry_counts.items():
        if int(actual_retry_map[ev_id].excess_delivery_count) != exp_cnt:
            raise AssertionError(
                f"Retry count mismatch for {ev_id}: actual={actual_retry_map[ev_id].excess_delivery_count}, expected={exp_cnt}"
            )
    print(f"[PASS] stg_billing_invoices: {len(expected_retry_counts)} retried events match 100%")


def verify_kpi_totals(client: bigquery.Client, manifest: dict[str, Any]) -> None:
    """Assert enrollment KPIs and month-boundary timezone drift counts match manifest."""
    kpi_q = f"""
        select
            count(*) as total_enrollments,
            countif(is_current_active) as current_active_enrollments,
            countif(is_completed) as completed_enrollments,
            sum(list_tuition_usd) as grain_safe_list_tuition_usd,
            sum(lifetime_net_cash_usd) as matched_lifetime_net_cash_usd,
            countif(
                extract(day from enrolled_datetime_local) = 1
                or date(enrolled_datetime_local) = last_day(date(enrolled_datetime_local), month)
            ) as eligible_month_boundary_enrollments,
            countif(enrolled_month_local != enrolled_month_utc) as total_drifted_enrollments
        from `{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.fct_enrollments`
    """
    row = next(iter(client.query(kpi_q).result()))
    exp = manifest["expected_kpi_totals"]
    d4 = manifest["defect_summary"]["defect_4_month_boundary_timezone_drift"]
    for fld in ("total_enrollments", "current_active_enrollments", "completed_enrollments"):
        if int(getattr(row, fld)) != int(exp[fld]):
            raise AssertionError(f"KPI {fld}: actual={getattr(row, fld)}, expected={exp[fld]}")
    for fld in ("grain_safe_list_tuition_usd", "matched_lifetime_net_cash_usd"):
        if exact_decimal(getattr(row, fld)) != exact_decimal(exp[fld]):
            raise AssertionError(f"KPI {fld}: actual={getattr(row, fld)}, expected={exp[fld]}")
    if int(row.eligible_month_boundary_enrollments) != int(d4["eligible_month_boundary_enrollments"]):
        raise AssertionError(
            f"eligible_month_boundary_enrollments: actual={row.eligible_month_boundary_enrollments}, "
            f"expected={d4['eligible_month_boundary_enrollments']}"
        )
    if int(row.total_drifted_enrollments) != int(d4["total_drifted_enrollments"]):
        raise AssertionError(
            f"total_drifted_enrollments: actual={row.total_drifted_enrollments}, "
            f"expected={d4['total_drifted_enrollments']}"
        )
    print(
        f"[PASS] fct_enrollments KPI & boundary drift totals: {row.total_enrollments:,} enrollments, "
        f"{row.total_drifted_enrollments}/{row.eligible_month_boundary_enrollments} boundary-drifted match 100%"
    )


def main() -> int:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    client = build_client()
    verify_monthly_reconciliation(client, manifest)
    verify_lead_cohorts(client, manifest)
    verify_orphans_and_retries(client, manifest)
    verify_kpi_totals(client, manifest)
    print("All BigQuery mart totals match docs/injected_defects_manifest.json 100%.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
