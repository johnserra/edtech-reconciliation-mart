with all_student_ids as (
    select distinct student_id
    from {{ ref('stg_lms_enrollments') }}
    where student_id is not null

    union distinct

    select distinct student_id
    from {{ ref('stg_crm_leads') }}
    where student_id is not null

    union distinct

    select distinct student_id
    from {{ ref('stg_billing_invoices') }}
    where student_id is not null
),

first_converted_lead as (
    select
        student_id,
        lead_id as first_converted_lead_id,
        acquisition_channel,
        converted_at_utc as first_converted_at_utc,
        acquisition_cost_usd as attributed_acquisition_cost_usd
    from {{ ref('stg_crm_leads') }}
    where is_converted
      and student_id is not null
    qualify row_number() over (
        partition by student_id
        order by converted_at_utc asc, lead_id asc
    ) = 1
),

student_enrollments as (
    select
        lms.student_id,
        count(*) as enrollment_count,
        countif(lms.enrollment_status = 'active') as active_enrollment_count,
        countif(lms.enrollment_status = 'completed') as completed_enrollment_count,
        min(lms.enrolled_at_utc) as first_enrolled_at_utc,
        max(lms.enrolled_at_utc) as latest_enrolled_at_utc,
        coalesce(sum(lms.list_tuition_usd), numeric '0') as lifetime_list_tuition_usd,
        coalesce(sum(coalesce(bridge.lifetime_net_cash_usd, numeric '0')), numeric '0') as lifetime_net_cash_usd
    from {{ ref('stg_lms_enrollments') }} as lms
    left join {{ ref('int_enrollment_revenue_bridge') }} as bridge
        on lms.enrollment_id = bridge.enrollment_id
    group by lms.student_id
)

select
    {{ dbt_utils.generate_surrogate_key(['all_student_ids.student_id']) }} as student_sk,
    all_student_ids.student_id,
    first_converted_lead.first_converted_lead_id,
    coalesce(first_converted_lead.acquisition_channel, 'Direct / Unattributed') as acquisition_channel,
    first_converted_lead.first_converted_at_utc,
    coalesce(first_converted_lead.attributed_acquisition_cost_usd, numeric '0') as attributed_acquisition_cost_usd,
    coalesce(student_enrollments.enrollment_count, 0) as enrollment_count,
    coalesce(student_enrollments.active_enrollment_count, 0) as active_enrollment_count,
    coalesce(student_enrollments.completed_enrollment_count, 0) as completed_enrollment_count,
    student_enrollments.first_enrolled_at_utc,
    student_enrollments.latest_enrolled_at_utc,
    coalesce(student_enrollments.lifetime_list_tuition_usd, numeric '0') as lifetime_list_tuition_usd,
    coalesce(student_enrollments.lifetime_net_cash_usd, numeric '0') as lifetime_net_cash_usd
from all_student_ids
left join first_converted_lead
    on all_student_ids.student_id = first_converted_lead.student_id
left join student_enrollments
    on all_student_ids.student_id = student_enrollments.student_id
