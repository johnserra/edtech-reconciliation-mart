select
    billing_event_sk,
    invoice_event_id,
    enrollment_id,
    student_id,
    orphan_reason_code,
    course_track,
    event_type,
    installment_number,
    amount_usd,
    currency,
    event_timestamp_utc,
    event_date_utc,
    event_month_utc,
    first_webhook_received_at_utc,
    delivery_count,
    excess_delivery_count
from {{ ref('int_billing_events_attributed') }}
where is_orphan
