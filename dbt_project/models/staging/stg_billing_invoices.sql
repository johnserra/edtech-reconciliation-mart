with source_rows as (
{{ normalized_billing_deliveries() }}
),

ranked_deliveries as (
    select
        *,
        count(*) over (partition by invoice_event_id) as delivery_count,
        row_number() over (
            partition by invoice_event_id
            order by
                webhook_received_at_utc asc,
                to_json_string(
                    struct(
                        enrollment_id,
                        student_id,
                        event_type,
                        installment_number,
                        amount_usd,
                        currency,
                        event_timestamp_utc
                    )
                ) asc
        ) as delivery_rank
    from source_rows
)

select
    {{ dbt_utils.generate_surrogate_key(['invoice_event_id']) }} as billing_event_sk,
    invoice_event_id,
    enrollment_id,
    student_id,
    event_type,
    installment_number,
    amount_usd,
    currency,
    event_timestamp_utc,
    date(event_timestamp_utc, 'UTC') as event_date_utc,
    date_trunc(date(event_timestamp_utc, 'UTC'), month) as event_month_utc,
    webhook_received_at_utc as first_webhook_received_at_utc,
    delivery_count,
    delivery_count - 1 as excess_delivery_count
from ranked_deliveries
where delivery_rank = 1
