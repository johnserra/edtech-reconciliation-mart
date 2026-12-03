-- Singular test: verifies the independent tuition bridge reconciles to net_cash_usd within $0.01.
select
    reconciliation_month_utc,
    course_track,
    list_tuition_usd,
    discount_usd,
    unpaid_change_usd,
    refund_usd,
    chargeback_usd,
    net_cash_usd,
    list_tuition_usd + discount_usd - unpaid_change_usd + refund_usd + chargeback_usd as bridge_predicted_cash_usd,
    net_cash_usd - (list_tuition_usd + discount_usd - unpaid_change_usd + refund_usd + chargeback_usd) as residual_usd
from {{ ref('fct_revenue_reconciliation') }}
where abs(
    net_cash_usd - (list_tuition_usd + discount_usd - unpaid_change_usd + refund_usd + chargeback_usd)
) > numeric '0.01'
