with matched_events as (
    select
        enrollment_id,
        event_type,
        amount_usd,
        event_timestamp_utc,
        excess_delivery_count
    from {{ ref('int_billing_events_attributed') }}
    where not is_orphan
),

aggregated as (
    select
        enrollment_id,
        count(*) as billing_event_count,
        countif(event_type = 'payment') as payment_event_count,
        coalesce(sum(excess_delivery_count), 0) as excess_delivery_count,
        coalesce(sum(case when event_type = 'invoice' then amount_usd else numeric '0' end), numeric '0') as gross_invoiced_usd,
        coalesce(sum(case when event_type = 'discount' then amount_usd else numeric '0' end), numeric '0') as discount_usd,
        coalesce(sum(case when event_type = 'payment' then amount_usd else numeric '0' end), numeric '0') as gross_paid_usd,
        coalesce(sum(case when event_type = 'refund' then amount_usd else numeric '0' end), numeric '0') as refund_usd,
        coalesce(sum(case when event_type = 'chargeback' then amount_usd else numeric '0' end), numeric '0') as chargeback_usd,
        min(event_timestamp_utc) as first_billing_event_at_utc,
        max(event_timestamp_utc) as last_billing_event_at_utc
    from matched_events
    group by enrollment_id
)

select
    enrollment_id,
    billing_event_count,
    payment_event_count,
    excess_delivery_count,
    gross_invoiced_usd,
    discount_usd,
    gross_paid_usd,
    refund_usd,
    chargeback_usd,
    gross_invoiced_usd + discount_usd - gross_paid_usd as unpaid_balance_usd,
    gross_paid_usd + refund_usd + chargeback_usd as lifetime_net_cash_usd,
    first_billing_event_at_utc,
    last_billing_event_at_utc
from aggregated
