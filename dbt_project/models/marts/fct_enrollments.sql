{{
    config(
        materialized='table',
        partition_by={
            'field': 'enrolled_date_utc',
            'data_type': 'date',
            'granularity': 'day'
        },
        cluster_by=['course_track', 'cohort_id']
    )
}}

with enrollments as (
    select *
    from {{ ref('stg_lms_enrollments') }}
),

bridge as (
    select *
    from {{ ref('int_enrollment_revenue_bridge') }}
)

select
    enrollments.enrollment_sk,
    enrollments.enrollment_id,
    {{ dbt_utils.generate_surrogate_key(['enrollments.student_id']) }} as student_sk,
    enrollments.student_id,
    {{ dbt_utils.generate_surrogate_key(['enrollments.course_id']) }} as course_sk,
    enrollments.course_id,
    enrollments.course_track,
    enrollments.cohort_id,
    enrollments.enrolled_at_local,
    enrollments.timezone_name,
    enrollments.enrolled_datetime_local,
    enrollments.enrolled_month_local,
    enrollments.enrolled_at_utc,
    enrollments.enrolled_date_utc,
    enrollments.enrolled_month_utc,
    enrollments.list_tuition_usd,
    enrollments.enrollment_status,
    enrollments.enrollment_status = 'active' as is_current_active,
    enrollments.enrollment_status = 'completed' as is_completed,
    enrollments.lessons_completed,
    enrollments.total_lessons,
    round(
        safe_divide(
            cast(enrollments.lessons_completed as numeric),
            cast(nullif(enrollments.total_lessons, 0) as numeric)
        ),
        4
    ) as lesson_completion_pct,
    enrollments.updated_at_utc,
    coalesce(bridge.billing_event_count, 0) as billing_event_count,
    coalesce(bridge.payment_event_count, 0) as payment_event_count,
    coalesce(bridge.excess_delivery_count, 0) as excess_delivery_count,
    coalesce(bridge.gross_invoiced_usd, numeric '0') as gross_invoiced_usd,
    coalesce(bridge.discount_usd, numeric '0') as discount_usd,
    coalesce(bridge.gross_paid_usd, numeric '0') as gross_paid_usd,
    coalesce(bridge.refund_usd, numeric '0') as refund_usd,
    coalesce(bridge.chargeback_usd, numeric '0') as chargeback_usd,
    coalesce(bridge.unpaid_balance_usd, numeric '0') as unpaid_balance_usd,
    coalesce(bridge.lifetime_net_cash_usd, numeric '0') as lifetime_net_cash_usd,
    bridge.first_billing_event_at_utc,
    bridge.last_billing_event_at_utc
from enrollments
left join bridge
    on enrollments.enrollment_id = bridge.enrollment_id
