with enrollment_monthly as (
    select
        enrolled_month_utc as reconciliation_month_utc,
        course_track,
        count(*) as new_enrollments,
        coalesce(sum(list_tuition_usd), numeric '0') as list_tuition_usd
    from {{ ref('stg_lms_enrollments') }}
    group by
        enrolled_month_utc,
        course_track
),

naive_fanout_monthly as (
    select
        lms.enrolled_month_utc as reconciliation_month_utc,
        lms.course_track,
        coalesce(sum(lms.list_tuition_usd), numeric '0') as naive_join_tuition_usd
    from {{ ref('stg_lms_enrollments') }} as lms
    left join {{ ref('stg_billing_invoices') }} as payments
        on lms.enrollment_id = payments.enrollment_id
       and payments.event_type = 'payment'
    group by
        lms.enrolled_month_utc,
        lms.course_track
),

local_tuition_monthly as (
    select
        enrolled_month_local as reconciliation_month_utc,
        course_track,
        coalesce(sum(list_tuition_usd), numeric '0') as local_tuition_usd
    from {{ ref('stg_lms_enrollments') }}
    group by
        enrolled_month_local,
        course_track
),

billing_monthly as (
    select
        event_month_utc as reconciliation_month_utc,
        course_track,
        coalesce(sum(case when event_type = 'invoice' then amount_usd else numeric '0' end), numeric '0') as gross_invoiced_usd,
        coalesce(sum(case when event_type = 'discount' then amount_usd else numeric '0' end), numeric '0') as discount_usd,
        coalesce(sum(case when event_type = 'payment' then amount_usd else numeric '0' end), numeric '0') as gross_paid_usd,
        coalesce(sum(case when event_type = 'refund' then amount_usd else numeric '0' end), numeric '0') as refund_usd,
        coalesce(sum(case when event_type = 'chargeback' then amount_usd else numeric '0' end), numeric '0') as chargeback_usd,
        countif(is_orphan) as orphan_event_count,
        coalesce(sum(case when is_orphan then amount_usd else numeric '0' end), numeric '0') as orphan_refund_usd,
        coalesce(sum(excess_delivery_count), 0) as excess_delivery_count
    from {{ ref('int_billing_events_attributed') }}
    group by
        event_month_utc,
        course_track
),

month_track_keys as (
    select reconciliation_month_utc, course_track from enrollment_monthly
    union distinct
    select reconciliation_month_utc, course_track from local_tuition_monthly
    union distinct
    select reconciliation_month_utc, course_track from billing_monthly
),

joined as (
    select
        keys.reconciliation_month_utc,
        keys.course_track,
        coalesce(enr.new_enrollments, 0) as new_enrollments,
        coalesce(naive.naive_join_tuition_usd, numeric '0') as naive_join_tuition_usd,
        coalesce(enr.list_tuition_usd, numeric '0') as list_tuition_usd,
        coalesce(local_m.local_tuition_usd, numeric '0') as local_tuition_usd,
        coalesce(bill.gross_invoiced_usd, numeric '0') as gross_invoiced_usd,
        coalesce(bill.discount_usd, numeric '0') as discount_usd,
        coalesce(bill.gross_paid_usd, numeric '0') as gross_paid_usd,
        coalesce(bill.refund_usd, numeric '0') as refund_usd,
        coalesce(bill.chargeback_usd, numeric '0') as chargeback_usd,
        coalesce(bill.orphan_event_count, 0) as orphan_event_count,
        coalesce(bill.orphan_refund_usd, numeric '0') as orphan_refund_usd,
        coalesce(bill.excess_delivery_count, 0) as excess_delivery_count
    from month_track_keys as keys
    left join enrollment_monthly as enr
        on keys.reconciliation_month_utc = enr.reconciliation_month_utc
       and keys.course_track = enr.course_track
    left join naive_fanout_monthly as naive
        on keys.reconciliation_month_utc = naive.reconciliation_month_utc
       and keys.course_track = naive.course_track
    left join local_tuition_monthly as local_m
        on keys.reconciliation_month_utc = local_m.reconciliation_month_utc
       and keys.course_track = local_m.course_track
    left join billing_monthly as bill
        on keys.reconciliation_month_utc = bill.reconciliation_month_utc
       and keys.course_track = bill.course_track
),

derived as (
    select
        {{ dbt_utils.generate_surrogate_key(['reconciliation_month_utc', 'course_track']) }} as reconciliation_sk,
        reconciliation_month_utc,
        course_track,
        new_enrollments,
        naive_join_tuition_usd,
        list_tuition_usd,
        naive_join_tuition_usd - list_tuition_usd as installment_fanout_overstatement_usd,
        local_tuition_usd,
        gross_invoiced_usd,
        discount_usd,
        gross_paid_usd,
        gross_invoiced_usd + discount_usd - gross_paid_usd as unpaid_change_usd,
        refund_usd,
        chargeback_usd,
        gross_paid_usd + refund_usd + chargeback_usd as net_cash_usd,
        local_tuition_usd - list_tuition_usd as local_minus_utc_tuition_usd,
        orphan_event_count,
        orphan_refund_usd,
        excess_delivery_count
    from joined
),

with_bridge as (
    select
        *,
        list_tuition_usd + discount_usd - unpaid_change_usd + refund_usd + chargeback_usd as bridge_predicted_cash_usd
    from derived
)

select
    reconciliation_sk,
    reconciliation_month_utc,
    course_track,
    new_enrollments,
    naive_join_tuition_usd,
    list_tuition_usd,
    installment_fanout_overstatement_usd,
    local_tuition_usd,
    gross_invoiced_usd,
    discount_usd,
    gross_paid_usd,
    unpaid_change_usd,
    refund_usd,
    chargeback_usd,
    net_cash_usd,
    local_minus_utc_tuition_usd,
    bridge_predicted_cash_usd,
    net_cash_usd - bridge_predicted_cash_usd as bridge_residual_usd,
    orphan_event_count,
    orphan_refund_usd,
    excess_delivery_count,
    case
        when abs(net_cash_usd - bridge_predicted_cash_usd) > numeric '0.01'
          or orphan_event_count > 0 then 'action_required'
        when net_cash_usd != list_tuition_usd then 'variance_explained'
        else 'reconciled'
    end as reconciliation_status
from with_bridge
