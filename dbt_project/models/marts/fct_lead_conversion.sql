with leads_ranked as (
    select
        lead_id,
        student_id,
        acquisition_channel,
        acquisition_cost_usd,
        lead_created_month_utc,
        converted_at_utc,
        is_converted,
        case
            when is_converted and student_id is not null then
                row_number() over (
                    partition by student_id
                    order by converted_at_utc asc, lead_id asc
                ) = 1
            else false
        end as is_first_student_conversion
    from {{ ref('stg_crm_leads') }}
),

aggregated as (
    select
        lead_created_month_utc,
        acquisition_channel,
        count(*) as lead_count,
        countif(is_converted) as converted_lead_count,
        countif(is_first_student_conversion) as newly_acquired_student_count,
        coalesce(sum(acquisition_cost_usd), numeric '0') as total_acquisition_cost_usd
    from leads_ranked
    group by
        lead_created_month_utc,
        acquisition_channel
)

select
    {{ dbt_utils.generate_surrogate_key(['lead_created_month_utc', 'acquisition_channel']) }} as lead_cohort_sk,
    lead_created_month_utc,
    acquisition_channel,
    lead_count,
    converted_lead_count,
    newly_acquired_student_count,
    total_acquisition_cost_usd,
    safe_divide(
        cast(converted_lead_count as numeric),
        cast(nullif(lead_count, 0) as numeric)
    ) as lead_conversion_rate,
    safe_divide(
        total_acquisition_cost_usd,
        cast(nullif(newly_acquired_student_count, 0) as numeric)
    ) as cac_per_new_student_usd
from aggregated
