select
    {{ dbt_utils.generate_surrogate_key(['course_id']) }} as course_sk,
    course_id,
    min(course_track) as course_track,
    max(total_lessons) as total_lessons,
    min(list_tuition_usd) as min_list_tuition_usd,
    max(list_tuition_usd) as max_list_tuition_usd,
    count(*) as total_enrollments
from {{ ref('stg_lms_enrollments') }}
group by course_id
