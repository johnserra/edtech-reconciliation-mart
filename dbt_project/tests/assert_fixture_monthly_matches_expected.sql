{{ config(enabled=(target.name == 'fixture')) }}

-- Fixture acceptance test: bidirectional comparison of all 11 monthly measures
-- against dbt_project/seeds/fixture_expected_monthly.csv.
with actual as (
    select
        reconciliation_month_utc,
        course_track,
        new_enrollments,
        naive_join_tuition_usd,
        list_tuition_usd,
        discount_usd,
        unpaid_change_usd,
        refund_usd,
        chargeback_usd,
        net_cash_usd,
        local_minus_utc_tuition_usd
    from {{ ref('fct_revenue_reconciliation') }}
),

expected as (
    select
        reconciliation_month_utc,
        course_track,
        new_enrollments,
        naive_join_tuition_usd,
        list_tuition_usd,
        discount_usd,
        unpaid_change_usd,
        refund_usd,
        chargeback_usd,
        net_cash_usd,
        local_minus_utc_tuition_usd
    from {{ ref('fixture_expected_monthly') }}
),

actual_minus_expected as (
    select 'actual_minus_expected' as diff_direction, * from actual
    except distinct
    select 'actual_minus_expected' as diff_direction, * from expected
),

expected_minus_actual as (
    select 'expected_minus_actual' as diff_direction, * from expected
    except distinct
    select 'expected_minus_actual' as diff_direction, * from actual
)

select * from actual_minus_expected
union all
select * from expected_minus_actual
