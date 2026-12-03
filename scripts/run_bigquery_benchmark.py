"""Run the cache-disabled BigQuery partition/cluster benchmark and record exact metrics."""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from bq_utils import ANALYTICS_DATASET, DEFAULT_PROJECT, build_client

REPO_ROOT = Path(__file__).resolve().parent.parent
RESULTS_PATH = REPO_ROOT / "docs" / "bigquery_benchmark_results.json"

BENCHMARK_QUERY_TEMPLATE = """
SELECT
    course_track,
    cohort_id,
    COUNT(*) AS enrollment_count,
    COUNTIF(is_completed) AS completed_count,
    SUM(list_tuition_usd) AS list_tuition_usd,
    SUM(lifetime_net_cash_usd) AS lifetime_net_cash_usd
FROM `{project}.{dataset}.{table}`
WHERE enrolled_date_utc BETWEEN DATE '2025-07-01' AND DATE '2025-09-30'
  AND course_track IN ('Data Analytics', 'Business English')
GROUP BY
    course_track,
    cohort_id
ORDER BY
    course_track,
    cohort_id
"""


def run_uncached(client: bigquery.Client, table_name: str) -> tuple[list[tuple[Any, ...]], dict[str, Any]]:
    """Execute benchmark SELECT with use_query_cache=False and return rows + job stats."""
    sql = BENCHMARK_QUERY_TEMPLATE.format(
        project=DEFAULT_PROJECT,
        dataset=ANALYTICS_DATASET,
        table=table_name,
    )
    job_config = bigquery.QueryJobConfig(use_query_cache=False)
    job = client.query(sql, job_config=job_config)
    rows = [tuple(row.values()) for row in job.result()]
    if job.cache_hit:
        raise AssertionError(f"Expected cache_hit=False for {table_name}, got True")
    stats = {
        "job_id": job.job_id,
        "table": f"{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.{table_name}",
        "cache_hit": bool(job.cache_hit),
        "total_bytes_processed": int(job.total_bytes_processed or 0),
        "total_bytes_billed": int(job.total_bytes_billed or 0),
        "slot_millis": int(job.slot_millis or 0),
        "row_count": len(rows),
    }
    return rows, stats


def main() -> int:
    client = build_client()
    unpart_table_name = f"fct_enrollments_unpartitioned_{uuid.uuid4().hex}"
    full_unpart_table = f"{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.{unpart_table_name}"
    part_table = f"{DEFAULT_PROJECT}.{ANALYTICS_DATASET}.fct_enrollments"
    owns_unpart_table = False

    try:
        create_sql = (
            f"CREATE TABLE `{full_unpart_table}` "
            "OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)) "
            f"AS SELECT * FROM `{part_table}`"
        )
        client.query(create_sql).result()
        owns_unpart_table = True

        rows_before, stats_before = run_uncached(client, unpart_table_name)
        rows_after, stats_after = run_uncached(client, "fct_enrollments")
    finally:
        if owns_unpart_table:
            client.delete_table(full_unpart_table, not_found_ok=True)

    if rows_before != rows_after:
        raise AssertionError("Benchmark query result mismatch between unpartitioned and partitioned tables!")

    bytes_before = stats_before["total_bytes_processed"]
    bytes_after = stats_after["total_bytes_processed"]
    bytes_saved = bytes_before - bytes_after
    reduction_pct = round((bytes_saved / bytes_before) * 100.0, 2) if bytes_before > 0 else 0.0

    results = {
        "filter_predicate": "enrolled_date_utc BETWEEN '2025-07-01' AND '2025-09-30' AND course_track IN ('Data Analytics', 'Business English')",
        "unpartitioned_baseline": stats_before,
        "partitioned_clustered": stats_after,
        "bytes_saved": bytes_saved,
        "bytes_reduction_pct": reduction_pct,
        "mb_before": round(bytes_before / (1024 * 1024), 2),
        "mb_after": round(bytes_after / (1024 * 1024), 2),
    }
    RESULTS_PATH.write_text(json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(results, indent=2))
    if bytes_saved <= 0:
        raise AssertionError(f"Expected positive byte reduction, got {bytes_saved}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
