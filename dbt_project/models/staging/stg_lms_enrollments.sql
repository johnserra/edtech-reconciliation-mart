with source_rows as (
    select
        nullif(trim(cast(enrollment_id as string)), '') as enrollment_id,
        nullif(trim(cast(student_id as string)), '') as student_id,
        nullif(trim(cast(course_id as string)), '') as course_id,
        nullif(trim(cast(course_track as string)), '') as course_track,
        nullif(trim(cast(cohort_id as string)), '') as cohort_id,
        nullif(trim(cast(enrolled_at_local as string)), '') as enrolled_at_local,
        nullif(trim(cast(timezone_name as string)), '') as timezone_name,
        cast(list_tuition_usd as numeric) as list_tuition_usd,
        lower(nullif(trim(cast(enrollment_status as string)), '')) as enrollment_status,
        cast(lessons_completed as int64) as lessons_completed,
        cast(total_lessons as int64) as total_lessons,
        cast(updated_at_utc as timestamp) as updated_at_utc
    from {{ raw_relation('lms_enrollments') }}
),

parsed as (
    select
        *,
        parse_datetime('%Y-%m-%d %H:%M:%S', enrolled_at_local) as enrolled_datetime_local
    from source_rows
)

select
    {{ dbt_utils.generate_surrogate_key(['enrollment_id']) }} as enrollment_sk,
    enrollment_id,
    student_id,
    course_id,
    course_track,
    cohort_id,
    enrolled_at_local,
    timezone_name,
    enrolled_datetime_local,
    date_trunc(date(enrolled_datetime_local), month) as enrolled_month_local,
    timestamp(enrolled_datetime_local, timezone_name) as enrolled_at_utc,
    date(timestamp(enrolled_datetime_local, timezone_name), 'UTC') as enrolled_date_utc,
    date_trunc(date(timestamp(enrolled_datetime_local, timezone_name), 'UTC'), month) as enrolled_month_utc,
    list_tuition_usd,
    enrollment_status,
    lessons_completed,
    total_lessons,
    updated_at_utc
from parsed
