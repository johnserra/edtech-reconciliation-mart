with source_rows as (
    select
        nullif(trim(cast(lead_id as string)), '') as lead_id,
        nullif(trim(cast(student_id as string)), '') as student_id,
        nullif(trim(cast(acquisition_channel as string)), '') as raw_acquisition_channel,
        cast(acquisition_cost_usd as numeric) as acquisition_cost_usd,
        cast(lead_created_at_utc as timestamp) as lead_created_at_utc,
        cast(converted_at_utc as timestamp) as converted_at_utc
    from {{ raw_relation('crm_leads') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['lead_id']) }} as lead_sk,
    lead_id,
    student_id,
    case lower(raw_acquisition_channel)
        when 'organic search' then 'Organic Search'
        when 'linkedin' then 'LinkedIn'
        when 'youtube' then 'YouTube'
        when 'referral' then 'Referral'
        when 'paid search' then 'Paid Search'
        else raw_acquisition_channel
    end as acquisition_channel,
    acquisition_cost_usd,
    lead_created_at_utc,
    date_trunc(date(lead_created_at_utc, 'UTC'), month) as lead_created_month_utc,
    converted_at_utc,
    converted_at_utc is not null as is_converted
from source_rows
