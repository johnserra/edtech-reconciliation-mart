-- Singular test: fails if any normalized billing delivery has a null/blank invoice_event_id
-- or if multiple deliveries of the same normalized invoice_event_id disagree on business payload.
with deliveries as (
{{ normalized_billing_deliveries() }}
)

select
    invoice_event_id,
    count(*) as delivery_count,
    count(
        distinct to_json_string(
            struct(
                enrollment_id,
                student_id,
                event_type,
                installment_number,
                amount_usd,
                currency,
                event_timestamp_utc
            )
        )
    ) as distinct_payload_count
from deliveries
group by invoice_event_id
having
    invoice_event_id is null
    or count(
        distinct to_json_string(
            struct(
                enrollment_id,
                student_id,
                event_type,
                installment_number,
                amount_usd,
                currency,
                event_timestamp_utc
            )
        )
    ) > 1
