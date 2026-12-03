-- Singular test: verifies stg_billing_invoices contains each distinct normalized source
-- business event exactly once and preserves total delivery count.
with raw_deliveries as (
{{ normalized_billing_deliveries() }}
),

raw_distinct as (
    select distinct
        invoice_event_id,
        enrollment_id,
        student_id,
        event_type,
        installment_number,
        amount_usd,
        currency,
        event_timestamp_utc
    from raw_deliveries
),

staged_events as (
    select
        invoice_event_id,
        enrollment_id,
        student_id,
        event_type,
        installment_number,
        amount_usd,
        currency,
        event_timestamp_utc
    from {{ ref('stg_billing_invoices') }}
),

missing_from_staged as (
    select 'missing_from_staged' as failure_type, *
    from raw_distinct
    except distinct
    select 'missing_from_staged' as failure_type, *
    from staged_events
),

unexpected_in_staged as (
    select 'unexpected_in_staged' as failure_type, *
    from staged_events
    except distinct
    select 'unexpected_in_staged' as failure_type, *
    from raw_distinct
),

delivery_count_mismatch as (
    select
        'delivery_count_mismatch' as failure_type,
        'TOTAL_DELIVERIES' as invoice_event_id,
        cast(null as string) as enrollment_id,
        cast(null as string) as student_id,
        cast(null as string) as event_type,
        cast(null as int64) as installment_number,
        cast(raw_cnt - staged_cnt as numeric) as amount_usd,
        cast(null as string) as currency,
        cast(null as timestamp) as event_timestamp_utc
    from (
        select
            (select count(*) from raw_deliveries) as raw_cnt,
            (select coalesce(sum(delivery_count), 0) from {{ ref('stg_billing_invoices') }}) as staged_cnt
    )
    where raw_cnt != staged_cnt
)

select * from missing_from_staged
union all
select * from unexpected_in_staged
union all
select * from delivery_count_mismatch
