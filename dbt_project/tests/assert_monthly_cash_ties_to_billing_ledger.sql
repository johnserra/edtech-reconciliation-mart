-- Singular test: independently ties monthly net cash, discounts, refunds,
-- chargebacks, and excess webhook deliveries in fct_revenue_reconciliation to stg_billing_invoices.
with billing_ledger as (
    select
        bill.event_month_utc as reconciliation_month_utc,
        coalesce(lms.course_track, 'Unassigned') as course_track,
        coalesce(sum(case when bill.event_type = 'discount' then bill.amount_usd else numeric '0' end), numeric '0') as discount_usd,
        coalesce(sum(case when bill.event_type = 'refund' then bill.amount_usd else numeric '0' end), numeric '0') as refund_usd,
        coalesce(sum(case when bill.event_type = 'chargeback' then bill.amount_usd else numeric '0' end), numeric '0') as chargeback_usd,
        coalesce(sum(case when bill.event_type in ('payment', 'refund', 'chargeback') then bill.amount_usd else numeric '0' end), numeric '0') as net_cash_usd,
        coalesce(sum(bill.excess_delivery_count), 0) as excess_delivery_count
    from {{ ref('stg_billing_invoices') }} as bill
    left join {{ ref('stg_lms_enrollments') }} as lms
        on bill.enrollment_id = lms.enrollment_id
    group by
        bill.event_month_utc,
        coalesce(lms.course_track, 'Unassigned')
),

recon_monthly as (
    select
        reconciliation_month_utc,
        course_track,
        discount_usd,
        refund_usd,
        chargeback_usd,
        net_cash_usd,
        excess_delivery_count
    from {{ ref('fct_revenue_reconciliation') }}
)

select
    coalesce(led.reconciliation_month_utc, rec.reconciliation_month_utc) as reconciliation_month_utc,
    coalesce(led.course_track, rec.course_track) as course_track,
    coalesce(led.net_cash_usd, numeric '0') as ledger_net_cash_usd,
    coalesce(rec.net_cash_usd, numeric '0') as recon_net_cash_usd,
    coalesce(led.excess_delivery_count, 0) as ledger_excess_deliveries,
    coalesce(rec.excess_delivery_count, 0) as recon_excess_deliveries
from billing_ledger as led
full outer join recon_monthly as rec
    on led.reconciliation_month_utc = rec.reconciliation_month_utc
   and led.course_track = rec.course_track
where coalesce(led.net_cash_usd, numeric '0') != coalesce(rec.net_cash_usd, numeric '0')
   or coalesce(led.discount_usd, numeric '0') != coalesce(rec.discount_usd, numeric '0')
   or coalesce(led.refund_usd, numeric '0') != coalesce(rec.refund_usd, numeric '0')
   or coalesce(led.chargeback_usd, numeric '0') != coalesce(rec.chargeback_usd, numeric '0')
   or coalesce(led.excess_delivery_count, 0) != coalesce(rec.excess_delivery_count, 0)
