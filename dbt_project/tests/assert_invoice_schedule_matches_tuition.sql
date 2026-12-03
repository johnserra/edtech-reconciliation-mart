-- Singular test: verifies every LMS enrollment's gross invoice schedule equals
-- list_tuition_usd in its UTC enrollment month, and each course_id maps to one track.
with invoice_totals as (
    select
        enrollment_id,
        coalesce(sum(amount_usd), numeric '0') as gross_invoiced_usd,
        countif(event_month_utc != enrolled_month_utc) as cross_month_invoice_count
    from {{ ref('int_billing_events_attributed') }}
    where not is_orphan
      and event_type = 'invoice'
    group by enrollment_id
),

schedule_mismatches as (
    select
        'invoice_schedule_mismatch' as failure_type,
        lms.enrollment_id as entity_id,
        lms.list_tuition_usd as expected_amount_usd,
        coalesce(inv.gross_invoiced_usd, numeric '0') as actual_amount_usd,
        coalesce(inv.cross_month_invoice_count, 0) as cross_month_invoice_count
    from {{ ref('stg_lms_enrollments') }} as lms
    left join invoice_totals as inv
        on lms.enrollment_id = inv.enrollment_id
    where lms.list_tuition_usd != coalesce(inv.gross_invoiced_usd, numeric '0')
       or coalesce(inv.cross_month_invoice_count, 0) > 0
),

course_track_conflicts as (
    select
        'course_track_conflict' as failure_type,
        course_id as entity_id,
        numeric '1' as expected_amount_usd,
        cast(count(distinct course_track) as numeric) as actual_amount_usd,
        0 as cross_month_invoice_count
    from {{ ref('stg_lms_enrollments') }}
    group by course_id
    having count(distinct course_track) > 1
)

select * from schedule_mismatches
union all
select * from course_track_conflicts
