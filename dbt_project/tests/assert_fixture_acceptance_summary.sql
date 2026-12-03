{{ config(enabled=(target.name == 'fixture')) }}

-- Fixture acceptance test: verifies exact scalar counts, identities, lead metrics,
-- and reconciliation statuses specified in PROJECT_SPEC.md for the hand-calculated fixture.
with checks as (
    select
        'raw_delivery_count' as check_name,
        (select count(*) from {{ ref('fixture_billing') }}) = 9 as passed
    union all
    select
        'staged_event_count',
        (select count(*) from {{ ref('stg_billing_invoices') }}) = 8
    union all
    select
        'r1_excess_delivery_count',
        (
            select coalesce(sum(excess_delivery_count), -1)
            from {{ ref('stg_billing_invoices') }}
            where invoice_event_id = 'R1'
        ) = 1
    union all
    select
        'matched_partial_refunds',
        (
            select count(*) = 2 and sum(amount_usd) = numeric '-50.00'
            from {{ ref('int_billing_events_attributed') }}
            where not is_orphan
              and event_type = 'refund'
              and invoice_event_id in ('R1', 'R2')
        )
    union all
    select
        'orphan_refund_r3',
        (
            select
                count(*) = 1
                and min(invoice_event_id) = 'R3'
                and min(orphan_reason_code) = 'missing_enrollment_id'
                and min(course_track) = 'Unassigned'
                and sum(amount_usd) = numeric '-15.00'
            from {{ ref('int_orphan_billing_events') }}
        )
    union all
    select
        'current_active_enrollment_e1',
        (
            select
                count(*) = 1
                and countif(is_current_active and enrollment_id = 'E1') = 1
            from {{ ref('fct_enrollments') }}
        )
    union all
    select
        'january_referral_lead_cohort',
        (
            select
                count(*) = 1
                and min(lead_created_month_utc) = date '2025-01-01'
                and min(acquisition_channel) = 'Referral'
                and min(lead_count) = 2
                and min(converted_lead_count) = 1
                and min(newly_acquired_student_count) = 1
                and min(total_acquisition_cost_usd) = numeric '30.00'
            from {{ ref('fct_lead_conversion') }}
        )
    union all
    select
        'reconciliation_statuses',
        (
            select
                count(*) = 3
                and countif(
                    reconciliation_month_utc = date '2025-01-01'
                    and course_track = 'Data Analytics'
                    and reconciliation_status = 'variance_explained'
                    and excess_delivery_count = 0
                ) = 1
                and countif(
                    reconciliation_month_utc = date '2025-02-01'
                    and course_track = 'Data Analytics'
                    and reconciliation_status = 'variance_explained'
                    and excess_delivery_count = 1
                ) = 1
                and countif(
                    reconciliation_month_utc = date '2025-02-01'
                    and course_track = 'Unassigned'
                    and reconciliation_status = 'action_required'
                    and orphan_event_count = 1
                ) = 1
            from {{ ref('fct_revenue_reconciliation') }}
        )
)

select check_name
from checks
where not passed
