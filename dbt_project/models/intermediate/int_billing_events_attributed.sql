with billing as (
    select *
    from {{ ref('stg_billing_invoices') }}
),

enrollments as (
    select
        enrollment_id,
        course_track,
        enrolled_month_utc
    from {{ ref('stg_lms_enrollments') }}
)

select
    billing.billing_event_sk,
    billing.invoice_event_id,
    billing.enrollment_id,
    billing.student_id,
    enrollments.enrollment_id is null as is_orphan,
    case
        when billing.enrollment_id is null then 'missing_enrollment_id'
        when enrollments.enrollment_id is null then 'unknown_enrollment_id'
        else cast(null as string)
    end as orphan_reason_code,
    coalesce(enrollments.course_track, 'Unassigned') as course_track,
    enrollments.enrolled_month_utc,
    billing.event_type,
    billing.installment_number,
    billing.amount_usd,
    billing.currency,
    billing.event_timestamp_utc,
    billing.event_date_utc,
    billing.event_month_utc,
    billing.first_webhook_received_at_utc,
    billing.delivery_count,
    billing.excess_delivery_count
from billing
left join enrollments
    on billing.enrollment_id = enrollments.enrollment_id
