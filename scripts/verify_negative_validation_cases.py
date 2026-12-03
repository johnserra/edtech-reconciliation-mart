"""Verify negative validation cases by running the actual dbt models and tests.

Loads the fixture CSVs into an exclusively created, UUID-named temporary
BigQuery dataset (`analytics_edtech_negtest_<uuid>`), runs the real dbt models
and tests against injected negative mutations using isolated per-invocation
artifact directories, and asserts the complete set of passing and non-passing
dbt results before deleting the temporary dataset.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Any

from google.cloud import bigquery
from google.oauth2 import service_account

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"
SEEDS_DIR = DBT_PROJECT_DIR / "seeds"
DBT_BIN = REPO_ROOT / ".venv" / "bin" / "dbt"

DEFAULT_PROJECT = (os.environ.get("GCP_PROJECT_ID") or "").strip() or "johnserra"
DEFAULT_LOCATION = "US"
DEFAULT_KEYFILE = Path.home() / ".config" / "gcloud" / "keys" / "johnserra-edtech-dbt-sa.json"

LMS_SCHEMA = [
    bigquery.SchemaField("enrollment_id", "STRING"),
    bigquery.SchemaField("student_id", "STRING"),
    bigquery.SchemaField("course_id", "STRING"),
    bigquery.SchemaField("course_track", "STRING"),
    bigquery.SchemaField("cohort_id", "STRING"),
    bigquery.SchemaField("enrolled_at_local", "STRING"),
    bigquery.SchemaField("timezone_name", "STRING"),
    bigquery.SchemaField("list_tuition_usd", "NUMERIC"),
    bigquery.SchemaField("enrollment_status", "STRING"),
    bigquery.SchemaField("lessons_completed", "INT64"),
    bigquery.SchemaField("total_lessons", "INT64"),
    bigquery.SchemaField("updated_at_utc", "TIMESTAMP"),
]

BILLING_SCHEMA = [
    bigquery.SchemaField("invoice_event_id", "STRING"),
    bigquery.SchemaField("enrollment_id", "STRING"),
    bigquery.SchemaField("student_id", "STRING"),
    bigquery.SchemaField("event_type", "STRING"),
    bigquery.SchemaField("installment_number", "INT64"),
    bigquery.SchemaField("amount_usd", "NUMERIC"),
    bigquery.SchemaField("currency", "STRING"),
    bigquery.SchemaField("event_timestamp_utc", "TIMESTAMP"),
    bigquery.SchemaField("webhook_received_at_utc", "TIMESTAMP"),
]

LEADS_SCHEMA = [
    bigquery.SchemaField("lead_id", "STRING"),
    bigquery.SchemaField("student_id", "STRING"),
    bigquery.SchemaField("acquisition_channel", "STRING"),
    bigquery.SchemaField("acquisition_cost_usd", "NUMERIC"),
    bigquery.SchemaField("lead_created_at_utc", "TIMESTAMP"),
    bigquery.SchemaField("converted_at_utc", "TIMESTAMP"),
]


def resolve_keyfile() -> Path:
    """Resolve the BigQuery service-account key path without hardcoding secrets."""
    keyfile = Path(os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", DEFAULT_KEYFILE))
    if not keyfile.exists():
        raise FileNotFoundError(f"Service account key not found at {keyfile}")
    return keyfile


def build_client(keyfile: Path) -> bigquery.Client:
    """Create an authenticated BigQuery client."""
    credentials = service_account.Credentials.from_service_account_file(str(keyfile))
    return bigquery.Client(project=DEFAULT_PROJECT, credentials=credentials, location=DEFAULT_LOCATION)


def load_csv_table(
    client: bigquery.Client,
    dataset_id: str,
    table_name: str,
    csv_path: Path,
    schema: list[bigquery.SchemaField],
) -> None:
    """Truncate and load a CSV file into BigQuery with an explicit schema."""
    table_ref = f"{DEFAULT_PROJECT}.{dataset_id}.{table_name}"
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        skip_leading_rows=1,
        source_format=bigquery.SourceFormat.CSV,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        allow_quoted_newlines=True,
    )
    with csv_path.open("rb") as handle:
        load_job = client.load_table_from_file(handle, table_ref, job_config=job_config)
    load_job.result()


def reset_raw_tables(client: bigquery.Client, dataset_id: str) -> None:
    """Reset the three raw source tables to the checked-in fixture baseline."""
    load_csv_table(client, dataset_id, "raw_lms_enrollments", SEEDS_DIR / "fixture_enrollments.csv", LMS_SCHEMA)
    load_csv_table(client, dataset_id, "raw_billing_invoices", SEEDS_DIR / "fixture_billing.csv", BILLING_SCHEMA)
    load_csv_table(client, dataset_id, "raw_crm_leads", SEEDS_DIR / "fixture_leads.csv", LEADS_SCHEMA)


def append_sql_rows(client: bigquery.Client, dataset_id: str, table_name: str, select_sql: str) -> None:
    """Insert negative-case rows into an isolated temporary raw table."""
    table_ref = f"`{DEFAULT_PROJECT}.{dataset_id}.{table_name}`"
    query = f"INSERT INTO {table_ref} {select_sql}"
    client.query(query).result()


def write_temp_profiles(profiles_dir: Path, keyfile: Path, dataset_id: str) -> None:
    """Write a temporary dbt profiles.yml targeting the isolated dataset."""
    content = f"""edtech_reconciliation_mart:
  target: negtest
  outputs:
    negtest:
      type: bigquery
      method: service-account
      project: {DEFAULT_PROJECT}
      dataset: {dataset_id}
      location: {DEFAULT_LOCATION}
      keyfile: {keyfile}
      threads: 4
      job_execution_timeout_seconds: 300
      priority: interactive
"""
    (profiles_dir / "profiles.yml").write_text(content, encoding="utf-8")


class IsolatedDbtRunner:
    """Runs dbt invocations with fresh per-call artifact dirs and unique ID checks."""

    def __init__(self, tmp_path: Path, profiles_dir: Path, dataset_id: str) -> None:
        self.tmp_path = tmp_path
        self.profiles_dir = profiles_dir
        self.dataset_id = dataset_id
        self.invocation_counter = 0
        self.seen_invocation_ids: set[str] = set()

    def run(self, subcommand: list[str]) -> tuple[int, dict[str, Any]]:
        """Invoke dbt in a fresh artifact directory and validate run_results.json."""
        self.invocation_counter += 1
        inv_dir = self.tmp_path / f"inv_{self.invocation_counter:02d}"
        inv_dir.mkdir(parents=False, exist_ok=False)
        target_path = inv_dir / "target"
        log_path = inv_dir / "logs"

        cmd = [
            str(DBT_BIN),
            *subcommand,
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(self.profiles_dir),
            "--target",
            "negtest",
            "--target-path",
            str(target_path),
            "--log-path",
            str(log_path),
            "--vars",
            json.dumps({"raw_dataset": self.dataset_id}),
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        results_file = target_path / "run_results.json"
        if not results_file.exists():
            raise RuntimeError(
                f"dbt {' '.join(subcommand)} did not produce {results_file} (rc={proc.returncode}):\n"
                f"{proc.stdout}\n{proc.stderr}"
            )
        run_results = json.loads(results_file.read_text(encoding="utf-8"))
        inv_id = run_results.get("metadata", {}).get("invocation_id")
        if not inv_id or inv_id in self.seen_invocation_ids:
            raise AssertionError(f"Expected fresh unique invocation_id, got {inv_id!r}")
        self.seen_invocation_ids.add(inv_id)
        return proc.returncode, run_results


def find_node_result(results: list[dict[str, Any]], test_name_prefix: str) -> dict[str, Any]:
    """Locate a single dbt result by test name prefix."""
    matches = [
        res
        for res in results
        if res["unique_id"].startswith(f"test.edtech_reconciliation_mart.{test_name_prefix}")
    ]
    if len(matches) != 1:
        found_ids = [res["unique_id"] for res in results]
        raise AssertionError(
            f"Expected 1 test matching '{test_name_prefix}', found {len(matches)} in {found_ids}"
        )
    return matches[0]


def format_result_summary(res: dict[str, Any]) -> str:
    """Format a concise human-readable summary for a dbt result entry."""
    parts = res["unique_id"].split(".")
    label = parts[2] if len(parts) >= 3 else res["unique_id"]
    return f"{label}={res.get('status')}(failures={res.get('failures')})"


def assert_run_outcomes(
    rc: int,
    run_results: dict[str, Any],
    expected_non_passing: dict[str, tuple[str, int]],
    required_passing_prefixes: list[str] | None = None,
) -> str:
    """Assert the complete set of passing and non-passing results for a dbt run."""
    results = run_results.get("results", [])
    if not results:
        raise AssertionError("dbt run_results.json contained zero executed nodes.")

    if not expected_non_passing and rc != 0:
        raise AssertionError(f"Expected dbt rc=0, got rc={rc}; results={results}")
    if expected_non_passing and rc == 0:
        raise AssertionError(f"Expected non-zero dbt exit code for {expected_non_passing}, got rc=0")

    actual_non_passing = [
        res for res in results if res.get("status") not in ("pass", "success")
    ]
    expected_unique_ids: set[str] = set()
    summaries: list[str] = []

    for prefix, (exp_status, exp_failures) in expected_non_passing.items():
        res = find_node_result(results, prefix)
        actual_status = res.get("status")
        actual_failures = res.get("failures")
        if actual_status != exp_status or actual_failures != exp_failures:
            raise AssertionError(
                f"Test {res['unique_id']} got status={actual_status} failures={actual_failures}, "
                f"expected status={exp_status} failures={exp_failures} (message={res.get('message')})"
            )
        expected_unique_ids.add(res["unique_id"])
        summaries.append(format_result_summary(res))

    actual_non_passing_ids = {res["unique_id"] for res in actual_non_passing}
    if actual_non_passing_ids != expected_unique_ids:
        unexpected = [
            f"{res['unique_id']}:{res.get('status')}(failures={res.get('failures')})"
            for res in actual_non_passing
            if res["unique_id"] not in expected_unique_ids
        ]
        missing = sorted(expected_unique_ids - actual_non_passing_ids)
        raise AssertionError(
            f"Non-passing test set mismatch. Unexpected={unexpected}, Missing={missing}"
        )

    for prefix in required_passing_prefixes or []:
        res = find_node_result(results, prefix)
        if res.get("status") != "pass":
            raise AssertionError(
                f"Expected passing test {res['unique_id']}, got status={res.get('status')} "
                f"failures={res.get('failures')}"
            )
        summaries.append(format_result_summary(res))

    return ", ".join(summaries) if summaries else f"all_passed({len(results)} nodes)"


def run_suite(client: bigquery.Client, keyfile: Path, dataset_id: str) -> list[tuple[str, str]]:
    """Execute baseline + 7 negative dbt test cases in the isolated dataset."""
    passed_cases: list[tuple[str, str]] = []

    with tempfile.TemporaryDirectory(prefix="edtech_dbt_negtest_") as tmp:
        tmp_path = Path(tmp)
        profiles_dir = tmp_path / "profiles"
        profiles_dir.mkdir(parents=True, exist_ok=True)
        write_temp_profiles(profiles_dir, keyfile, dataset_id)
        runner = IsolatedDbtRunner(tmp_path, profiles_dir, dataset_id)

        # Case 0: Baseline clean fixture rows pass dbt run + core dbt tests.
        reset_raw_tables(client, dataset_id)
        rc, res_run0 = runner.run(["run"])
        assert_run_outcomes(rc, res_run0, expected_non_passing={})

        rc, res0 = runner.run(
            [
                "test",
                "--select",
                "stg_lms_enrollments stg_billing_invoices stg_crm_leads "
                "int_orphan_billing_events assert_consistent_webhook_payloads "
                "assert_staging_preserves_distinct_billing_events "
                "assert_invoice_schedule_matches_tuition",
            ]
        )
        detail0 = assert_run_outcomes(
            rc,
            res0,
            expected_non_passing={},
            required_passing_prefixes=[
                "assert_consistent_webhook_payloads",
                "assert_staging_preserves_distinct_billing_events",
                "assert_invoice_schedule_matches_tuition",
                "stg_billing_invoices_valid_amount_sign_by_event_type",
            ],
        )
        passed_cases.append(("baseline_clean_data_passes", detail0))

        # Case 1: Singleton delivery with null invoice_event_id fails webhook consistency test.
        reset_raw_tables(client, dataset_id)
        append_sql_rows(
            client,
            dataset_id,
            "raw_billing_invoices",
            """
            select
                cast(null as string), 'E1', 'S1', 'payment', 1, numeric '10.00', 'USD',
                timestamp '2025-02-08 10:00:00 UTC', timestamp '2025-02-08 10:01:00 UTC'
            """,
        )
        rc, res1 = runner.run(["test", "--select", "assert_consistent_webhook_payloads"])
        passed_cases.append(
            (
                "negative_null_invoice_event_id",
                assert_run_outcomes(
                    rc,
                    res1,
                    expected_non_passing={"assert_consistent_webhook_payloads": ("fail", 1)},
                ),
            )
        )

        # Case 2: Replaying R1 with a mutated amount fails webhook consistency test.
        reset_raw_tables(client, dataset_id)
        append_sql_rows(
            client,
            dataset_id,
            "raw_billing_invoices",
            """
            select
                'R1', 'E1', 'S1', 'refund', 2, numeric '-30.00', 'USD',
                timestamp '2025-02-04 10:00:00 UTC', timestamp '2025-02-04 10:05:00 UTC'
            """,
        )
        rc, res2 = runner.run(["test", "--select", "assert_consistent_webhook_payloads"])
        passed_cases.append(
            (
                "negative_mutated_replay_amount",
                assert_run_outcomes(
                    rc,
                    res2,
                    expected_non_passing={"assert_consistent_webhook_payloads": ("fail", 1)},
                ),
            )
        )

        # Case 3: Padded ID (' P1 ') with identical amount (500.00) but different enrollment_id ('E2')
        # must fail BOTH assert_consistent_webhook_payloads and assert_staging_preserves_distinct_billing_events.
        reset_raw_tables(client, dataset_id)
        append_sql_rows(
            client,
            dataset_id,
            "raw_billing_invoices",
            """
            select
                ' P1 ', 'E2', 'S1', 'payment', 1, numeric '500.00', 'USD',
                timestamp '2025-01-31 23:58:00 UTC', timestamp '2025-02-01 00:05:00 UTC'
            """,
        )
        rc, res3 = runner.run(
            [
                "test",
                "--select",
                "assert_consistent_webhook_payloads assert_staging_preserves_distinct_billing_events",
            ]
        )
        passed_cases.append(
            (
                "negative_padded_id_equal_amount_collision",
                assert_run_outcomes(
                    rc,
                    res3,
                    expected_non_passing={
                        "assert_consistent_webhook_payloads": ("fail", 1),
                        "assert_staging_preserves_distinct_billing_events": ("fail", 1),
                    },
                ),
            )
        )

        # Case 4: Orphan with null event_type fails ONLY not_null_int_orphan_billing_events_event_type.
        reset_raw_tables(client, dataset_id)
        append_sql_rows(
            client,
            dataset_id,
            "raw_billing_invoices",
            """
            select
                'O_NULL', cast(null as string), 'S1', cast(null as string), 1, numeric '-10.00', 'USD',
                timestamp '2025-02-08 10:00:00 UTC', timestamp '2025-02-08 10:01:00 UTC'
            """,
        )
        rc, res4 = runner.run(["test", "--select", "int_orphan_billing_events"])
        passed_cases.append(
            (
                "negative_null_orphan_event_type",
                assert_run_outcomes(
                    rc,
                    res4,
                    expected_non_passing={
                        "not_null_int_orphan_billing_events_event_type": ("fail", 1),
                    },
                    required_passing_prefixes=[
                        "accepted_values_int_orphan_billing_events_event_type__refund",
                    ],
                ),
            )
        )

        # Case 5: Cancelling unmatched invoice (+100) and discount (-100) fail ONLY accepted_values: ['refund'].
        reset_raw_tables(client, dataset_id)
        append_sql_rows(
            client,
            dataset_id,
            "raw_billing_invoices",
            """
            select
                'O_INV', 'E_UNKNOWN', 'S1', 'invoice', 1, numeric '100.00', 'USD',
                timestamp '2025-02-08 10:00:00 UTC', timestamp '2025-02-08 10:01:00 UTC'
            union all
            select
                'O_DISC', 'E_UNKNOWN', 'S1', 'discount', 1, numeric '-100.00', 'USD',
                timestamp '2025-02-08 10:00:00 UTC', timestamp '2025-02-08 10:01:00 UTC'
            """,
        )
        rc, res5 = runner.run(["test", "--select", "int_orphan_billing_events"])
        passed_cases.append(
            (
                "negative_cancelling_non_refund_orphans",
                assert_run_outcomes(
                    rc,
                    res5,
                    expected_non_passing={
                        "accepted_values_int_orphan_billing_events_event_type__refund": ("fail", 2),
                    },
                    required_passing_prefixes=[
                        "not_null_int_orphan_billing_events_event_type",
                    ],
                ),
            )
        )

        # Case 6: Positive refund (+25.00) leaves reconciliation ties green and fails ONLY staging sign contract.
        reset_raw_tables(client, dataset_id)
        append_sql_rows(
            client,
            dataset_id,
            "raw_billing_invoices",
            """
            select
                'R_POS', 'E1', 'S1', 'refund', 2, numeric '25.00', 'USD',
                timestamp '2025-02-08 10:00:00 UTC', timestamp '2025-02-08 10:01:00 UTC'
            """,
        )
        rc_run6, res_run6 = runner.run(["run", "--select", "fct_revenue_reconciliation"])
        assert_run_outcomes(rc_run6, res_run6, expected_non_passing={})

        rc, res6 = runner.run(
            [
                "test",
                "--select",
                "stg_billing_invoices fct_revenue_reconciliation "
                "assert_monthly_cash_ties_to_billing_ledger "
                "assert_tuition_bridge_reconciles_to_cash",
            ]
        )
        passed_cases.append(
            (
                "negative_positive_refund_sign",
                assert_run_outcomes(
                    rc,
                    res6,
                    expected_non_passing={
                        "stg_billing_invoices_valid_amount_sign_by_event_type": ("fail", 1),
                    },
                    required_passing_prefixes=[
                        "assert_monthly_cash_ties_to_billing_ledger",
                        "assert_tuition_bridge_reconciles_to_cash",
                    ],
                ),
            )
        )

        # Case 7: Two cancelling one-cent invoice schedule errors (-$0.01 and +$0.01) fail exact schedule test.
        reset_raw_tables(client, dataset_id)
        append_sql_rows(
            client,
            dataset_id,
            "raw_lms_enrollments",
            """
            select
                'E_UNDER', 'S1', 'C1', 'Data Analytics', '2025-Q1-A',
                '2025-01-15 12:00:00', 'Europe/Istanbul', numeric '100.00', 'active', 1, 10,
                timestamp '2025-02-28 12:00:00 UTC'
            union all
            select
                'E_OVER', 'S1', 'C1', 'Data Analytics', '2025-Q1-A',
                '2025-01-15 12:00:00', 'Europe/Istanbul', numeric '100.00', 'active', 1, 10,
                timestamp '2025-02-28 12:00:00 UTC'
            """,
        )
        append_sql_rows(
            client,
            dataset_id,
            "raw_billing_invoices",
            """
            select
                'I_UNDER', 'E_UNDER', 'S1', 'invoice', 1, numeric '99.99', 'USD',
                timestamp '2025-01-15 09:00:00 UTC', timestamp '2025-01-15 09:01:00 UTC'
            union all
            select
                'I_OVER', 'E_OVER', 'S1', 'invoice', 1, numeric '100.01', 'USD',
                timestamp '2025-01-15 09:00:00 UTC', timestamp '2025-01-15 09:01:00 UTC'
            """,
        )
        rc, res7 = runner.run(["test", "--select", "assert_invoice_schedule_matches_tuition"])
        passed_cases.append(
            (
                "negative_one_cent_invoice_schedule_errors",
                assert_run_outcomes(
                    rc,
                    res7,
                    expected_non_passing={"assert_invoice_schedule_matches_tuition": ("fail", 2)},
                ),
            )
        )

    return passed_cases


def main() -> int:
    keyfile = resolve_keyfile()
    client = build_client(keyfile)
    dataset_id = f"analytics_edtech_negtest_{uuid.uuid4().hex}"
    full_dataset_id = f"{DEFAULT_PROJECT}.{dataset_id}"

    dataset = bigquery.Dataset(full_dataset_id)
    dataset.location = DEFAULT_LOCATION
    dataset.default_table_expiration_ms = 3600 * 1000
    owns_dataset = False

    try:
        client.create_dataset(dataset, exists_ok=False)
        owns_dataset = True
        cases = run_suite(client, keyfile, dataset_id)
        for name, detail in cases:
            print(f"[PASS] {name}: {detail}")
        print(f"Verified {len(cases)}/{len(cases)} dbt negative validation cases.")
        return 0
    finally:
        if owns_dataset:
            client.delete_dataset(full_dataset_id, delete_contents=True, not_found_ok=True)


if __name__ == "__main__":
    sys.exit(main())
