{% macro normalized_billing_deliveries() %}
    select
        nullif(trim(cast(invoice_event_id as string)), '') as invoice_event_id,
        nullif(trim(cast(enrollment_id as string)), '') as enrollment_id,
        nullif(trim(cast(student_id as string)), '') as student_id,
        lower(nullif(trim(cast(event_type as string)), '')) as event_type,
        cast(installment_number as int64) as installment_number,
        cast(amount_usd as numeric) as amount_usd,
        upper(nullif(trim(cast(currency as string)), '')) as currency,
        cast(event_timestamp_utc as timestamp) as event_timestamp_utc,
        cast(webhook_received_at_utc as timestamp) as webhook_received_at_utc
    from {{ raw_relation('billing_invoices') }}
{% endmacro %}
