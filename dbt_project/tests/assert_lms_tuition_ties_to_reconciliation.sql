-- Singular test: ties enrollment counts and list tuition in stg_lms_enrollments
-- to fct_revenue_reconciliation by UTC month and track, and asserts local-vs-UTC drift nets to zero.
with lms_monthly as (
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

recon_monthly as (
    select
        reconciliation_month_utc,
        course_track,
        new_enrollments,
        list_tuition_usd
    from {{ ref('fct_revenue_reconciliation') }}
),

monthly_mismatches as (
    select
        'monthly_lms_mismatch' as failure_type,
        coalesce(lms.reconciliation_month_utc, recon.reconciliation_month_utc) as reconciliation_month_utc,
        coalesce(lms.course_track, recon.course_track) as course_track,
        coalesce(lms.new_enrollments, 0) as expected_enrollments,
        coalesce(recon.new_enrollments, 0) as actual_enrollments,
        coalesce(lms.list_tuition_usd, numeric '0') as expected_tuition_usd,
        coalesce(recon.list_tuition_usd, numeric '0') as actual_tuition_usd
    from lms_monthly as lms
    full outer join recon_monthly as recon
        on lms.reconciliation_month_utc = recon.reconciliation_month_utc
       and lms.course_track = recon.course_track
    where coalesce(lms.new_enrollments, 0) != coalesce(recon.new_enrollments, 0)
       or coalesce(lms.list_tuition_usd, numeric '0') != coalesce(recon.list_tuition_usd, numeric '0')
),

timing_diagnostic_nonzero as (
    select
        'local_minus_utc_nonzero' as failure_type,
        date '1970-01-01' as reconciliation_month_utc,
        'ALL_TRACKS' as course_track,
        0 as expected_enrollments,
        0 as actual_enrollments,
        numeric '0' as expected_tuition_usd,
        coalesce(sum(local_minus_utc_tuition_usd), numeric '0') as actual_tuition_usd
    from {{ ref('fct_revenue_reconciliation') }}
    having coalesce(sum(local_minus_utc_tuition_usd), numeric '0') != numeric '0'
)

select * from monthly_mismatches
union all
select * from timing_diagnostic_nonzero
