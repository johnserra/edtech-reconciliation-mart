-- BigQuery Partitioning & Clustering Benchmark
-- Compare bytes processed and slot ms (with query cache DISABLED) between:
--   1. An exclusively created, UUID-named unpartitioned, unclustered copy
--   2. The partitioned (DAY on `enrolled_date_utc`) and clustered (`course_track`, `cohort_id`)
--      mart table (`fct_enrollments`) built by dbt.
--
-- Note: BigQuery Scripting (`BEGIN ... EXCEPTION`) tracks ownership via `created_table`
-- so cleanup never drops a table it did not exclusively create.
-- Reproduced deterministically with `use_query_cache = FALSE` by `scripts/run_bigquery_benchmark.py`.

DECLARE unpart_table STRING DEFAULT CONCAT(
    'johnserra.analytics_edtech.fct_enrollments_unpartitioned_',
    REPLACE(GENERATE_UUID(), '-', '')
);
DECLARE created_table BOOL DEFAULT FALSE;

BEGIN
    -- Step 1: Exclusively create an unpartitioned baseline copy with a 1-hour TTL
    EXECUTE IMMEDIATE FORMAT(
        """
        CREATE TABLE `%s`
        OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR))
        AS
        SELECT *
        FROM `johnserra.analytics_edtech.fct_enrollments`
        """,
        unpart_table
    );
    SET created_table = TRUE;

    -- Step 2: Baseline query against the unpartitioned copy (run with query cache disabled)
    EXECUTE IMMEDIATE FORMAT(
        """
        SELECT
            course_track,
            cohort_id,
            COUNT(*) AS enrollment_count,
            COUNTIF(is_completed) AS completed_count,
            SUM(list_tuition_usd) AS list_tuition_usd,
            SUM(lifetime_net_cash_usd) AS lifetime_net_cash_usd
        FROM `%s`
        WHERE enrolled_date_utc BETWEEN DATE '2025-07-01' AND DATE '2025-09-30'
          AND course_track IN ('Data Analytics', 'Business English')
        GROUP BY
            course_track,
            cohort_id
        ORDER BY
            course_track,
            cohort_id
        """,
        unpart_table
    );

    -- Step 3: Optimized query against partitioned + clustered fct_enrollments (run with query cache disabled)
    SELECT
        course_track,
        cohort_id,
        COUNT(*) AS enrollment_count,
        COUNTIF(is_completed) AS completed_count,
        SUM(list_tuition_usd) AS list_tuition_usd,
        SUM(lifetime_net_cash_usd) AS lifetime_net_cash_usd
    FROM `johnserra.analytics_edtech.fct_enrollments`
    WHERE enrolled_date_utc BETWEEN DATE '2025-07-01' AND DATE '2025-09-30'
      AND course_track IN ('Data Analytics', 'Business English')
    GROUP BY
        course_track,
        cohort_id
    ORDER BY
        course_track,
        cohort_id;

    IF created_table THEN
        EXECUTE IMMEDIATE FORMAT('DROP TABLE IF EXISTS `%s`', unpart_table);
    END IF;
EXCEPTION WHEN ERROR THEN
    IF created_table THEN
        EXECUTE IMMEDIATE FORMAT('DROP TABLE IF EXISTS `%s`', unpart_table);
    END IF;
    RAISE;
END;
