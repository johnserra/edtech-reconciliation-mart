"""Export verified BigQuery marts and dbt run summary to versioned CSVs for Tableau Public.

Enforces:
1. Pre-flight check on `data/exports/latest` (refuses overwriting a non-symlink).
2. Strict `dbt` artifact validation (`manifest.json` + `run_results.json` from `build`/`test`,
   matching `invocation_id`, complete enabled test coverage, and zero test failures).
3. Warehouse freshness & snapshot isolation (`FOR SYSTEM_TIME AS OF @snapshot_ts`).
4. Exact unrounded `Decimal` cross-mart algebraic & FK validation before publishing.
5. Atomic versioned directory + relative `latest` symlink swap with rollback and
   error-isolated `finally` cleanup.
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Callable, Iterable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from bq_utils import ANALYTICS_DATASET, DEFAULT_PROJECT, build_client
from xlsx_exporter import XLSX_FILENAME, write_xlsx_bundle

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT_ROOT = REPO_ROOT / "data" / "exports"
DEFAULT_DBT_TARGET_DIR = REPO_ROOT / "dbt_project" / "target"
DEFAULT_GITHUB_REPO = (os.environ.get("GITHUB_REPO") or "").strip() or "johnserra/edtech-reconciliation-mart"
DEFAULT_GITHUB_BRANCH = "main"
DEFAULT_GITHUB_REF = f"refs/heads/{DEFAULT_GITHUB_BRANCH}"
DEFAULT_GITHUB_WORKFLOW = "dbt_ci.yml"
DEFAULT_CI_ARTIFACT_NAME = "dbt-dev-test-artifacts"
ALLOWED_CI_EVENTS: tuple[str, ...] = ("push", "workflow_dispatch")

_ALLOWED_TEST_STATUSES = frozenset({"pass", "warn", "fail", "error", "skipped"})
_GITHUB_DIGITS_RE = re.compile(r"^[1-9][0-9]*$")
_GITHUB_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_GITHUB_REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def _validate_github_repo_slug(repo: str) -> str:
    """Validate and normalize a GitHub `OWNER/REPO` slug."""
    cleaned = repo.strip() if isinstance(repo, str) else ""
    if not _GITHUB_REPO_RE.fullmatch(cleaned):
        raise ValueError(f"Invalid GitHub repository {repo!r}; expected 'OWNER/REPO'")
    return cleaned


@dataclasses.dataclass(frozen=True)
class MartTableSpec:
    """Explicit BigQuery column projection, types, and deterministic ordering for export."""

    table_name: str
    csv_filename: str
    columns: tuple[tuple[str, str], ...]
    order_by: str


MART_SPECS: tuple[MartTableSpec, ...] = (
    MartTableSpec(
        table_name="dim_students",
        csv_filename="dim_students.csv",
        columns=(
            ("student_sk", "STRING"),
            ("student_id", "STRING"),
            ("first_converted_lead_id", "STRING"),
            ("acquisition_channel", "STRING"),
            ("first_converted_at_utc", "TIMESTAMP"),
            ("attributed_acquisition_cost_usd", "NUMERIC"),
            ("enrollment_count", "INT64"),
            ("active_enrollment_count", "INT64"),
            ("completed_enrollment_count", "INT64"),
            ("first_enrolled_at_utc", "TIMESTAMP"),
            ("latest_enrolled_at_utc", "TIMESTAMP"),
            ("lifetime_list_tuition_usd", "NUMERIC"),
            ("lifetime_net_cash_usd", "NUMERIC"),
        ),
        order_by="student_id ASC",
    ),
    MartTableSpec(
        table_name="dim_courses",
        csv_filename="dim_courses.csv",
        columns=(
            ("course_sk", "STRING"),
            ("course_id", "STRING"),
            ("course_track", "STRING"),
            ("total_lessons", "INT64"),
            ("min_list_tuition_usd", "NUMERIC"),
            ("max_list_tuition_usd", "NUMERIC"),
            ("total_enrollments", "INT64"),
        ),
        order_by="course_id ASC",
    ),
    MartTableSpec(
        table_name="fct_enrollments",
        csv_filename="fct_enrollments.csv",
        columns=(
            ("enrollment_sk", "STRING"),
            ("enrollment_id", "STRING"),
            ("student_sk", "STRING"),
            ("student_id", "STRING"),
            ("course_sk", "STRING"),
            ("course_id", "STRING"),
            ("course_track", "STRING"),
            ("cohort_id", "STRING"),
            ("enrolled_at_local", "STRING"),
            ("timezone_name", "STRING"),
            ("enrolled_datetime_local", "DATETIME"),
            ("enrolled_month_local", "DATE"),
            ("enrolled_at_utc", "TIMESTAMP"),
            ("enrolled_date_utc", "DATE"),
            ("enrolled_month_utc", "DATE"),
            ("list_tuition_usd", "NUMERIC"),
            ("enrollment_status", "STRING"),
            ("is_current_active", "BOOL"),
            ("is_completed", "BOOL"),
            ("lessons_completed", "INT64"),
            ("total_lessons", "INT64"),
            ("lesson_completion_pct", "NUMERIC"),
            ("updated_at_utc", "TIMESTAMP"),
            ("billing_event_count", "INT64"),
            ("payment_event_count", "INT64"),
            ("excess_delivery_count", "INT64"),
            ("gross_invoiced_usd", "NUMERIC"),
            ("discount_usd", "NUMERIC"),
            ("gross_paid_usd", "NUMERIC"),
            ("refund_usd", "NUMERIC"),
            ("chargeback_usd", "NUMERIC"),
            ("unpaid_balance_usd", "NUMERIC"),
            ("lifetime_net_cash_usd", "NUMERIC"),
            ("first_billing_event_at_utc", "TIMESTAMP"),
            ("last_billing_event_at_utc", "TIMESTAMP"),
        ),
        order_by="enrollment_id ASC",
    ),
    MartTableSpec(
        table_name="fct_lead_conversion",
        csv_filename="fct_lead_conversion.csv",
        columns=(
            ("lead_cohort_sk", "STRING"),
            ("lead_created_month_utc", "DATE"),
            ("acquisition_channel", "STRING"),
            ("lead_count", "INT64"),
            ("converted_lead_count", "INT64"),
            ("newly_acquired_student_count", "INT64"),
            ("total_acquisition_cost_usd", "NUMERIC"),
            ("lead_conversion_rate", "NUMERIC"),
            ("cac_per_new_student_usd", "NUMERIC"),
        ),
        order_by="lead_created_month_utc ASC, acquisition_channel ASC",
    ),
    MartTableSpec(
        table_name="fct_revenue_reconciliation",
        csv_filename="fct_revenue_reconciliation.csv",
        columns=(
            ("reconciliation_sk", "STRING"),
            ("reconciliation_month_utc", "DATE"),
            ("course_track", "STRING"),
            ("new_enrollments", "INT64"),
            ("naive_join_tuition_usd", "NUMERIC"),
            ("list_tuition_usd", "NUMERIC"),
            ("installment_fanout_overstatement_usd", "NUMERIC"),
            ("local_tuition_usd", "NUMERIC"),
            ("gross_invoiced_usd", "NUMERIC"),
            ("discount_usd", "NUMERIC"),
            ("gross_paid_usd", "NUMERIC"),
            ("unpaid_change_usd", "NUMERIC"),
            ("refund_usd", "NUMERIC"),
            ("chargeback_usd", "NUMERIC"),
            ("net_cash_usd", "NUMERIC"),
            ("local_minus_utc_tuition_usd", "NUMERIC"),
            ("bridge_predicted_cash_usd", "NUMERIC"),
            ("bridge_residual_usd", "NUMERIC"),
            ("orphan_event_count", "INT64"),
            ("orphan_refund_usd", "NUMERIC"),
            ("excess_delivery_count", "INT64"),
            ("reconciliation_status", "STRING"),
        ),
        order_by="reconciliation_month_utc ASC, course_track ASC",
    ),
)

DBT_SUMMARY_COLUMN_SPECS: tuple[tuple[str, str], ...] = (
    ("run_source", "STRING"),
    ("github_run_id", "STRING"),
    ("github_sha", "STRING"),
    ("dbt_invocation_id", "STRING"),
    ("dbt_version", "STRING"),
    ("dbt_command", "STRING"),
    ("target_name", "STRING"),
    ("dbt_run_generated_at_utc", "TIMESTAMP"),
    ("last_ci_run_at_utc", "TIMESTAMP"),
    ("last_ci_run_date_utc", "DATE"),
    ("total_models_in_manifest", "INT64"),
    ("models_built_count", "INT64"),
    ("data_tests_total", "INT64"),
    ("unit_tests_total", "INT64"),
    ("total_tests", "INT64"),
    ("passed_tests", "INT64"),
    ("warned_tests", "INT64"),
    ("failed_tests", "INT64"),
    ("errored_tests", "INT64"),
    ("skipped_tests", "INT64"),
    ("test_pass_rate", "NUMERIC"),
)

DBT_SUMMARY_COLUMNS: tuple[str, ...] = tuple(col for col, _ in DBT_SUMMARY_COLUMN_SPECS)

ALL_TABLEAU_SHEET_SPECS: tuple[tuple[str, str, tuple[tuple[str, str], ...]], ...] = (
    *(
        (spec.table_name, spec.csv_filename, spec.columns)
        for spec in MART_SPECS
    ),
    ("dbt_run_summary", "dbt_run_summary.csv", DBT_SUMMARY_COLUMN_SPECS),
)


@dataclasses.dataclass(frozen=True)
class DbtRunSummary:
    """Validated metadata and test counts derived from dbt and CI artifacts."""

    run_source: str
    github_run_id: str
    github_sha: str
    dbt_invocation_id: str
    dbt_version: str
    dbt_command: str
    target_name: str
    generated_at_utc: datetime
    dbt_run_generated_at_utc: str
    last_ci_run_at_utc: str
    last_ci_run_date_utc: str
    total_models_in_manifest: int
    models_built_count: int
    data_tests_total: int
    unit_tests_total: int
    total_tests: int
    passed_tests: int
    warned_tests: int
    failed_tests: int
    errored_tests: int
    skipped_tests: int
    test_pass_rate: str

    def as_csv_row(self) -> list[str]:
        return [
            self.run_source,
            self.github_run_id,
            self.github_sha,
            self.dbt_invocation_id,
            self.dbt_version,
            self.dbt_command,
            self.target_name,
            self.dbt_run_generated_at_utc,
            self.last_ci_run_at_utc,
            self.last_ci_run_date_utc,
            str(self.total_models_in_manifest),
            str(self.models_built_count),
            str(self.data_tests_total),
            str(self.unit_tests_total),
            str(self.total_tests),
            str(self.passed_tests),
            str(self.warned_tests),
            str(self.failed_tests),
            str(self.errored_tests),
            str(self.skipped_tests),
            self.test_pass_rate,
        ]


def _parse_utc_timestamp(raw_ts: str, label: str) -> datetime:
    """Parse an ISO-8601 timestamp string into a UTC-aware datetime."""
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        raise AssertionError(f"Missing UTC timestamp for {label}")
    parsed = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise AssertionError(f"Expected timezone-aware timestamp for {label}, got {raw_ts!r}")
    return parsed.astimezone(UTC)


def _format_utc_iso(dt: datetime) -> str:
    """Format a UTC datetime deterministically as ISO-8601 with trailing Z."""
    dt_utc = dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    fmt = "%Y-%m-%dT%H:%M:%SZ" if dt_utc.microsecond == 0 else "%Y-%m-%dT%H:%M:%S.%fZ"
    return dt_utc.strftime(fmt)


def exact_decimal(val: Any) -> Decimal:
    """Convert a BigQuery NUMERIC, int, or decimal string to normalized Decimal without float."""
    if val is None or isinstance(val, (float, bool)):
        raise TypeError(
            f"Expected exact numeric value (Decimal, int, str), got {type(val).__name__}: {val!r}"
        )
    dec = val if isinstance(val, Decimal) else Decimal(str(val))
    if dec == 0:
        return Decimal("0")
    return dec


def serialize_value(val: Any, bq_type: str) -> str:
    """Serialize a BigQuery field value cleanly with zero float coercion."""
    if val is None:
        return ""

    if bq_type == "STRING":
        return str(val)

    if bq_type == "NUMERIC":
        return format(exact_decimal(val), "f")

    if bq_type == "INT64":
        if isinstance(val, bool) or not isinstance(val, int):
            raise TypeError(f"Expected int for INT64 field, got {type(val).__name__}: {val!r}")
        return str(val)

    if bq_type == "BOOL":
        if not isinstance(val, bool):
            raise TypeError(f"Expected bool for BOOL field, got {type(val).__name__}: {val!r}")
        return "true" if val else "false"

    if bq_type == "DATE":
        if isinstance(val, datetime) or not isinstance(val, date):
            raise TypeError(f"Expected date for DATE field, got {type(val).__name__}: {val!r}")
        return val.isoformat()

    if bq_type == "DATETIME":
        if not isinstance(val, datetime) or val.tzinfo is not None:
            raise TypeError(f"Expected naive datetime for DATETIME field, got {val!r}")
        return val.strftime("%Y-%m-%d %H:%M:%S")

    if bq_type == "TIMESTAMP":
        if not isinstance(val, datetime):
            raise TypeError(f"Expected datetime for TIMESTAMP field, got {type(val).__name__}: {val!r}")
        return _format_utc_iso(val)

    raise ValueError(f"Unsupported BigQuery field type {bq_type!r}")


def validate_manifest_mart_relations(
    manifest: dict[str, Any],
    project: str,
    dataset: str,
) -> None:
    """Bind every exported mart's `(project, dataset, table_name)` to the validated dbt manifest."""
    enabled_nodes = [
        (uid, node)
        for uid, node in manifest.get("nodes", {}).items()
        if node.get("resource_type") == "model"
        and node.get("config", {}).get("enabled", True)
        and node.get("package_name", "edtech_reconciliation_mart") == "edtech_reconciliation_mart"
    ]
    for spec in MART_SPECS:
        matches = [(uid, node) for uid, node in enabled_nodes if node.get("name") == spec.table_name]
        if len(matches) != 1:
            raise AssertionError(
                f"Expected exactly 1 enabled manifest model node for {spec.table_name}, found {len(matches)}"
            )
        uid, node = matches[0]
        db = node.get("database")
        schema = node.get("schema")
        identifier = node.get("alias") or node.get("name")
        if (db, schema, identifier) != (project, dataset, spec.table_name):
            raise AssertionError(
                f"Manifest relation mismatch for {uid!r}: manifest=({db!r}, {schema!r}, {identifier!r}), "
                f"export_target=({project!r}, {dataset!r}, {spec.table_name!r})"
            )
        raw_rel = node.get("relation_name")
        if not isinstance(raw_rel, str) or not raw_rel.strip():
            raise AssertionError(f"Manifest model node {uid!r} is missing relation_name")
        rel_parts = tuple(part.strip("`\"'") for part in raw_rel.split("."))
        if rel_parts != (project, dataset, spec.table_name):
            raise AssertionError(
                f"Manifest relation_name mismatch for {uid!r}: expected "
                f"{(project, dataset, spec.table_name)!r}, got {raw_rel!r}"
            )


def _validate_ci_provenance(
    ci_meta_path: Path,
    *,
    dbt_invocation_id: str,
    generated_at_utc: datetime,
    expected_github_repo: str,
    expected_github_ref: str,
) -> tuple[str, str]:
    """Validate GitHub Actions CI provenance metadata paired with dbt dev test artifacts."""
    expected_github_repo = _validate_github_repo_slug(expected_github_repo)
    ci_meta = json.loads(ci_meta_path.read_text(encoding="utf-8"))
    if ci_meta.get("github_repository") != expected_github_repo:
        raise AssertionError(
            f"CI metadata repository mismatch: expected {expected_github_repo!r}, got {ci_meta.get('github_repository')!r}"
        )
    if ci_meta.get("github_ref") != expected_github_ref:
        raise AssertionError(
            f"CI metadata ref mismatch: expected {expected_github_ref!r}, got {ci_meta.get('github_ref')!r}"
        )
    if ci_meta.get("github_event_name") not in ALLOWED_CI_EVENTS:
        raise AssertionError(
            f"CI metadata event mismatch: expected one of {ALLOWED_CI_EVENTS!r}, "
            f"got {ci_meta.get('github_event_name')!r}"
        )

    github_run_id = str(ci_meta.get("github_run_id", ""))
    github_run_attempt = str(ci_meta.get("github_run_attempt", ""))
    github_sha = str(ci_meta.get("github_sha", ""))
    if not _GITHUB_DIGITS_RE.fullmatch(github_run_id):
        raise AssertionError(f"Invalid CI metadata github_run_id: {github_run_id!r}")
    if not _GITHUB_DIGITS_RE.fullmatch(github_run_attempt):
        raise AssertionError(f"Invalid CI metadata github_run_attempt: {github_run_attempt!r}")
    if not _GITHUB_SHA_RE.fullmatch(github_sha):
        raise AssertionError(f"Invalid CI metadata github_sha: {github_sha!r}")

    if ci_meta.get("dbt_invocation_id") != dbt_invocation_id:
        raise AssertionError(
            f"CI metadata invocation_id mismatch: {ci_meta.get('dbt_invocation_id')!r} != {dbt_invocation_id!r}"
        )

    ci_completed = _parse_utc_timestamp(
        ci_meta.get("ci_completed_at_utc", ""),
        "ci_run_metadata.ci_completed_at_utc",
    )
    if ci_completed != generated_at_utc:
        raise AssertionError(
            f"CI metadata ci_completed_at_utc mismatch: {ci_completed.isoformat()} != {generated_at_utc.isoformat()}"
        )
    return github_run_id, github_sha


def validate_dbt_run_summary(
    dbt_target_dir: Path,
    expected_target: str = "dev",
    strict_tests: bool = True,
    project: str = DEFAULT_PROJECT,
    dataset: str = ANALYTICS_DATASET,
    require_ci_provenance: bool = True,
    expected_github_repo: str = DEFAULT_GITHUB_REPO,
    expected_github_ref: str = DEFAULT_GITHUB_REF,
) -> DbtRunSummary:
    """Validate dbt `manifest.json` + `run_results.json` (+ CI provenance) and build summary counts."""
    run_results_path = dbt_target_dir / "run_results.json"
    manifest_path = dbt_target_dir / "manifest.json"
    if not run_results_path.is_file():
        raise FileNotFoundError(f"Missing dbt run_results.json at {run_results_path}")
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Missing dbt manifest.json at {manifest_path}")

    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    rr_meta = run_results.get("metadata", {})
    mf_meta = manifest.get("metadata", {})
    rr_invocation = rr_meta.get("invocation_id")
    mf_invocation = mf_meta.get("invocation_id")
    if not rr_invocation or rr_invocation != mf_invocation:
        raise AssertionError(
            f"invocation_id mismatch between run_results ({rr_invocation!r}) and manifest ({mf_invocation!r})"
        )

    args = run_results.get("args", {})
    dbt_command = args.get("which")
    if dbt_command not in {"build", "test"}:
        raise AssertionError(
            f"dbt run_results must come from 'build' or 'test', got {dbt_command!r}"
        )

    target_name = args.get("target")
    if target_name != expected_target:
        raise AssertionError(
            f"dbt run_results target mismatch: expected {expected_target!r}, got {target_name!r}"
        )

    if args.get("select"):
        raise AssertionError(f"Partial --select run is disallowed for export: {args.get('select')!r}")

    exclude_arg = args.get("exclude") or []
    disallowed_excludes = [item for item in exclude_arg if item != "resource_type:seed"]
    if disallowed_excludes:
        raise AssertionError(f"Disallowed --exclude filter in dbt run_results: {disallowed_excludes!r}")

    validate_manifest_mart_relations(manifest, project=project, dataset=dataset)

    enabled_models = {
        uid
        for uid, node in manifest.get("nodes", {}).items()
        if node.get("resource_type") == "model" and node.get("config", {}).get("enabled", True)
    }
    expected_data_tests = {
        uid
        for uid, node in manifest.get("nodes", {}).items()
        if node.get("resource_type") == "test" and node.get("config", {}).get("enabled", True)
    }
    expected_unit_tests = {
        uid
        for uid, node in manifest.get("unit_tests", {}).items()
        if node.get("config", {}).get("enabled", True)
    }
    expected_test_ids = expected_data_tests | expected_unit_tests

    seen_ids: set[str] = set()
    executed_tests: dict[str, str] = {}
    models_built_count = 0

    for item in run_results.get("results", []):
        uid = item.get("unique_id")
        if not uid:
            raise AssertionError("Encountered dbt result entry without unique_id")
        if uid in seen_ids:
            raise AssertionError(f"Duplicate unique_id in dbt run_results: {uid!r}")
        seen_ids.add(uid)

        status = item.get("status")
        if uid in expected_test_ids or uid.startswith(("test.", "unit_test.")):
            if status not in _ALLOWED_TEST_STATUSES:
                raise AssertionError(
                    f"Unexpected test execution status {status!r} for {uid!r} (expected one of {sorted(_ALLOWED_TEST_STATUSES)})"
                )
            executed_tests[uid] = status
        else:
            if status != "success":
                raise AssertionError(f"Non-test dbt node {uid!r} did not succeed: status={status!r}")
            if uid in enabled_models:
                models_built_count += 1

    if dbt_command == "build" and models_built_count != len(enabled_models):
        raise AssertionError(
            f"Expected all {len(enabled_models)} models built in 'dbt build', found {models_built_count}"
        )

    missing_tests = expected_test_ids - set(executed_tests)
    extra_tests = set(executed_tests) - expected_test_ids
    if missing_tests or extra_tests:
        raise AssertionError(
            f"Executed dbt tests do not match enabled manifest tests "
            f"(missing={len(missing_tests)}, extra={len(extra_tests)})"
        )

    total_tests = len(expected_test_ids)
    if total_tests <= 0:
        raise AssertionError("Manifest contains zero enabled dbt tests")

    passed_tests = sum(1 for s in executed_tests.values() if s == "pass")
    warned_tests = sum(1 for s in executed_tests.values() if s == "warn")
    failed_tests = sum(1 for s in executed_tests.values() if s == "fail")
    errored_tests = sum(1 for s in executed_tests.values() if s == "error")
    skipped_tests = sum(1 for s in executed_tests.values() if s == "skipped")

    if strict_tests and passed_tests != total_tests:
        raise AssertionError(
            f"Refusing export with non-passing dbt tests: passed={passed_tests}/{total_tests}, "
            f"warned={warned_tests}, failed={failed_tests}, errored={errored_tests}, skipped={skipped_tests}"
        )

    rate = (Decimal(passed_tests) / Decimal(total_tests)).quantize(
        Decimal("0.000001"), rounding=ROUND_HALF_UP
    )
    if passed_tests < total_tests and rate >= Decimal("1.000000"):
        rate = Decimal("0.999999")

    generated_at_utc = _parse_utc_timestamp(rr_meta.get("generated_at", ""), "run_results.metadata.generated_at")
    dbt_run_generated_at_utc = _format_utc_iso(generated_at_utc)

    ci_meta_path = dbt_target_dir / "ci_run_metadata.json"
    if ci_meta_path.is_file():
        github_run_id, github_sha = _validate_ci_provenance(
            ci_meta_path,
            dbt_invocation_id=str(rr_invocation),
            generated_at_utc=generated_at_utc,
            expected_github_repo=expected_github_repo,
            expected_github_ref=expected_github_ref,
        )
        run_source = "github_actions"
        last_ci_run_at_utc = dbt_run_generated_at_utc
        last_ci_run_date_utc = generated_at_utc.date().isoformat()
    elif require_ci_provenance:
        raise FileNotFoundError(
            f"Missing GitHub Actions CI provenance file at {ci_meta_path}. "
            "Pass `--fetch-latest-ci` (or `--dbt-target-dir <ci-artifact-dir>`) for CI-backed dashboard exports, "
            "or pass `--allow-local-dbt-run` for local pre-CI development exports."
        )
    else:
        run_source = "local"
        github_run_id = ""
        github_sha = ""
        last_ci_run_at_utc = ""
        last_ci_run_date_utc = ""

    return DbtRunSummary(
        run_source=run_source,
        github_run_id=github_run_id,
        github_sha=github_sha,
        dbt_invocation_id=str(rr_invocation),
        dbt_version=str(rr_meta.get("dbt_version") or "unknown"),
        dbt_command=str(dbt_command),
        target_name=str(target_name),
        generated_at_utc=generated_at_utc,
        dbt_run_generated_at_utc=dbt_run_generated_at_utc,
        last_ci_run_at_utc=last_ci_run_at_utc,
        last_ci_run_date_utc=last_ci_run_date_utc,
        total_models_in_manifest=len(enabled_models),
        models_built_count=models_built_count,
        data_tests_total=len(expected_data_tests),
        unit_tests_total=len(expected_unit_tests),
        total_tests=total_tests,
        passed_tests=passed_tests,
        warned_tests=warned_tests,
        failed_tests=failed_tests,
        errored_tests=errored_tests,
        skipped_tests=skipped_tests,
        test_pass_rate=format(rate, "f"),
    )


@dataclasses.dataclass(frozen=True)
class VerifiedGitHubRun:
    """Eligible GitHub Actions workflow run validated prior to artifact download."""

    run_id: str
    head_sha: str
    head_branch: str
    event: str
    created_at_utc: datetime
    run_attempt: str | None = None


def _expected_workflow_path(workflow: str) -> str:
    return workflow if "/" in workflow else f".github/workflows/{workflow}"


def _validate_eligible_github_run(
    *,
    run_id: str,
    status: str | None,
    conclusion: str | None,
    event: str | None,
    head_branch: str | None,
    head_sha: str | None,
    created_at: str | None,
    expected_branch: str,
    repo: str,
    workflow: str,
    workflow_path: str | None = None,
    repo_full_name: str | None = None,
    head_repo_full_name: str | None = None,
    run_attempt: str | None = None,
) -> VerifiedGitHubRun:
    """Validate that a GitHub Actions run matches workflow, branch, event, and success rules."""
    if not _GITHUB_DIGITS_RE.fullmatch(run_id):
        raise ValueError(f"Invalid GitHub run ID {run_id!r}")
    if status != "completed":
        raise AssertionError(f"GitHub run {run_id} is not completed (status={status!r})")
    if conclusion != "success":
        raise AssertionError(f"GitHub run {run_id} did not succeed (conclusion={conclusion!r})")
    if event not in ALLOWED_CI_EVENTS:
        raise AssertionError(
            f"GitHub run {run_id} event {event!r} is ineligible (expected one of {ALLOWED_CI_EVENTS!r})"
        )
    if head_branch != expected_branch:
        raise AssertionError(
            f"GitHub run {run_id} branch mismatch: expected {expected_branch!r}, got {head_branch!r}"
        )
    if not isinstance(head_sha, str) or not _GITHUB_SHA_RE.fullmatch(head_sha):
        raise AssertionError(f"Invalid GitHub run {run_id} headSha: {head_sha!r}")

    if workflow_path is not None:
        clean_path = workflow_path.split("@", 1)[0]
        expected_path = _expected_workflow_path(workflow)
        if clean_path != expected_path:
            raise AssertionError(
                f"GitHub run {run_id} workflow mismatch: expected {expected_path!r}, got {workflow_path!r}"
            )
    if repo_full_name is not None and repo_full_name != repo:
        raise AssertionError(
            f"GitHub run {run_id} repository mismatch: expected {repo!r}, got {repo_full_name!r}"
        )
    if head_repo_full_name is not None and head_repo_full_name != repo:
        raise AssertionError(
            f"GitHub run {run_id} head repository mismatch: expected {repo!r}, got {head_repo_full_name!r}"
        )
    if run_attempt is not None and not _GITHUB_DIGITS_RE.fullmatch(run_attempt):
        raise AssertionError(f"Invalid GitHub run {run_id} run_attempt: {run_attempt!r}")

    created_at_utc = _parse_utc_timestamp(created_at or "", f"github run {run_id} created_at")
    return VerifiedGitHubRun(
        run_id=run_id,
        head_sha=head_sha,
        head_branch=head_branch,
        event=event,
        created_at_utc=created_at_utc,
        run_attempt=run_attempt,
    )


def _inspect_github_run(
    *,
    repo: str,
    run_id: str,
    workflow: str,
    branch: str,
    runner: Callable[..., subprocess.CompletedProcess[str]],
) -> VerifiedGitHubRun:
    """Inspect a specific GitHub Actions run via `gh api` and enforce full eligibility rules."""
    repo = _validate_github_repo_slug(repo)
    resolved_run_id = str(run_id)
    if not _GITHUB_DIGITS_RE.fullmatch(resolved_run_id):
        raise ValueError(f"Invalid GitHub run ID {resolved_run_id!r}")
    view_cmd = ["gh", "api", f"repos/{repo}/actions/runs/{resolved_run_id}"]
    run_resp = runner(view_cmd, check=True, capture_output=True, text=True)
    run_data = json.loads(run_resp.stdout)
    if str(run_data.get("id", "")) != resolved_run_id:
        raise AssertionError(
            f"GitHub API returned run id {run_data.get('id')!r} for requested run {resolved_run_id!r}"
        )
    raw_attempt = run_data.get("run_attempt")
    if raw_attempt is None:
        raise AssertionError(f"GitHub run {resolved_run_id} response missing run_attempt")
    repo_meta = run_data.get("repository") or {}
    head_repo_meta = run_data.get("head_repository") or {}
    return _validate_eligible_github_run(
        run_id=resolved_run_id,
        status=run_data.get("status"),
        conclusion=run_data.get("conclusion"),
        event=run_data.get("event"),
        head_branch=run_data.get("head_branch"),
        head_sha=run_data.get("head_sha"),
        created_at=run_data.get("created_at"),
        expected_branch=branch,
        repo=repo,
        workflow=workflow,
        workflow_path=str(run_data.get("path", "")),
        repo_full_name=repo_meta.get("full_name"),
        head_repo_full_name=head_repo_meta.get("full_name"),
        run_attempt=str(raw_attempt),
    )


def fetch_latest_ci_artifacts(
    dest_dir: Path,
    repo: str = DEFAULT_GITHUB_REPO,
    workflow: str = DEFAULT_GITHUB_WORKFLOW,
    branch: str = DEFAULT_GITHUB_BRANCH,
    run_id: str | None = None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> Path:
    """Download retained GitHub Actions `dbt-dev-test-artifacts` into a fresh directory."""
    repo = _validate_github_repo_slug(repo)
    if dest_dir.exists() or dest_dir.is_symlink():
        raise FileExistsError(f"Refusing to overwrite existing artifact directory: {dest_dir}")

    if run_id is None:
        candidates: list[VerifiedGitHubRun] = []
        for event_name in ALLOWED_CI_EVENTS:
            list_cmd = [
                "gh",
                "run",
                "list",
                "--repo",
                repo,
                "--workflow",
                workflow,
                "--branch",
                branch,
                "--event",
                event_name,
                "--status",
                "success",
                "--limit",
                "1",
                "--json",
                "databaseId,headSha,headBranch,event,status,conclusion,createdAt",
            ]
            listed = runner(list_cmd, check=True, capture_output=True, text=True)
            runs = json.loads(listed.stdout)
            for item in runs:
                candidates.append(
                    _validate_eligible_github_run(
                        run_id=str(item.get("databaseId", "")),
                        status=item.get("status"),
                        conclusion=item.get("conclusion"),
                        event=item.get("event"),
                        head_branch=item.get("headBranch"),
                        head_sha=item.get("headSha"),
                        created_at=item.get("createdAt"),
                        expected_branch=branch,
                        repo=repo,
                        workflow=workflow,
                    )
                )
        if not candidates:
            raise RuntimeError(
                f"No successful {workflow!r} runs for events {ALLOWED_CI_EVENTS!r} on branch {branch!r} of {repo}"
            )
        newest_candidate = max(candidates, key=lambda run: (run.created_at_utc, int(run.run_id)))
        selected = _inspect_github_run(
            repo=repo,
            run_id=newest_candidate.run_id,
            workflow=workflow,
            branch=branch,
            runner=runner,
        )
    else:
        selected = _inspect_github_run(
            repo=repo,
            run_id=str(run_id),
            workflow=workflow,
            branch=branch,
            runner=runner,
        )

    dest_dir.mkdir(parents=True, exist_ok=False)
    owns_dest_dir = True
    try:
        download_cmd = [
            "gh",
            "run",
            "download",
            selected.run_id,
            "--repo",
            repo,
            "--name",
            DEFAULT_CI_ARTIFACT_NAME,
            "--dir",
            str(dest_dir),
        ]
        runner(download_cmd, check=True, capture_output=True, text=True)

        ci_meta_path = dest_dir / "ci_run_metadata.json"
        if not ci_meta_path.is_file():
            raise FileNotFoundError(f"Downloaded CI artifact missing {ci_meta_path.name} in {dest_dir}")
        ci_meta = json.loads(ci_meta_path.read_text(encoding="utf-8"))
        if str(ci_meta.get("github_run_id", "")) != selected.run_id:
            raise AssertionError(
                f"Downloaded artifact github_run_id ({ci_meta.get('github_run_id')!r}) != requested run {selected.run_id!r}"
            )
        if ci_meta.get("github_sha") != selected.head_sha:
            raise AssertionError(
                f"Downloaded artifact github_sha ({ci_meta.get('github_sha')!r}) != expected headSha {selected.head_sha!r}"
            )
        if ci_meta.get("github_event_name") != selected.event:
            raise AssertionError(
                f"Downloaded artifact github_event_name ({ci_meta.get('github_event_name')!r}) != {selected.event!r}"
            )
        if ci_meta.get("github_ref") != f"refs/heads/{branch}":
            raise AssertionError(
                f"Downloaded artifact github_ref ({ci_meta.get('github_ref')!r}) != refs/heads/{branch!r}"
            )
        if ci_meta.get("github_repository") != repo:
            raise AssertionError(
                f"Downloaded artifact github_repository ({ci_meta.get('github_repository')!r}) != {repo!r}"
            )
        artifact_attempt = str(ci_meta.get("github_run_attempt", ""))
        if not _GITHUB_DIGITS_RE.fullmatch(artifact_attempt):
            raise AssertionError(f"Invalid downloaded artifact github_run_attempt: {artifact_attempt!r}")
        if selected.run_attempt is None or int(artifact_attempt) > int(selected.run_attempt):
            raise AssertionError(
                f"Downloaded artifact github_run_attempt ({artifact_attempt!r}) "
                f"exceeds workflow run_attempt ({selected.run_attempt!r})"
            )
        return dest_dir
    except Exception:
        if owns_dest_dir and dest_dir.exists():
            try:
                shutil.rmtree(dest_dir)
            except OSError as cleanup_exc:
                print(
                    f"WARNING: failed to clean up downloaded artifact directory {dest_dir}: {cleanup_exc}",
                    file=sys.stderr,
                )
        raise


def _fetch_snapshot_timestamp(client: bigquery.Client) -> datetime:
    """Query BigQuery for a single authoritative snapshot timestamp."""
    row = next(iter(client.query("SELECT CURRENT_TIMESTAMP() AS snapshot_ts").result()))
    ts = row["snapshot_ts"] if isinstance(row, dict) else row.snapshot_ts
    if not isinstance(ts, datetime):
        raise TypeError(f"Expected datetime snapshot_ts, got {type(ts).__name__}: {ts!r}")
    return ts.astimezone(UTC) if ts.tzinfo is not None else ts.replace(tzinfo=UTC)


def _verify_mart_freshness(
    client: bigquery.Client,
    project: str,
    dataset: str,
    snapshot_ts: datetime,
    dbt_generated_at_utc: datetime,
) -> None:
    """Verify every mart is a materialized TABLE matching target identity and dbt freshness."""
    max_allowed_modified = dbt_generated_at_utc + timedelta(seconds=5)
    for spec in MART_SPECS:
        table = client.get_table(f"{project}.{dataset}.{spec.table_name}")
        for attr_name, expected_val in (
            ("project", project),
            ("dataset_id", dataset),
            ("table_id", spec.table_name),
        ):
            actual_val = getattr(table, attr_name, None)
            if actual_val is not None and actual_val != expected_val:
                raise AssertionError(
                    f"BigQuery table {attr_name} mismatch for {spec.table_name}: "
                    f"expected {expected_val!r}, got {actual_val!r}"
                )
        if getattr(table, "table_type", "TABLE") != "TABLE":
            raise AssertionError(
                f"Expected materialized TABLE for {spec.table_name}, got {getattr(table, 'table_type', None)!r}"
            )
        modified = table.modified
        if modified is None:
            raise AssertionError(f"Missing table.modified metadata for {spec.table_name}")
        modified_utc = modified.astimezone(UTC) if modified.tzinfo is not None else modified.replace(tzinfo=UTC)
        if modified_utc > snapshot_ts:
            raise AssertionError(
                f"Mart {spec.table_name} modified ({modified_utc.isoformat()}) after snapshot_ts ({snapshot_ts.isoformat()})"
            )
        if modified_utc > max_allowed_modified:
            raise AssertionError(
                f"Stale dbt run_results.json: {spec.table_name} modified ({modified_utc.isoformat()}) "
                f"after dbt run ({dbt_generated_at_utc.isoformat()})"
            )


def _query_mart_rows(
    client: bigquery.Client,
    project: str,
    dataset: str,
    spec: MartTableSpec,
    snapshot_ts: datetime,
) -> list[Any]:
    """Query a BigQuery mart at a single snapshot timestamp with explicit columns and ordering."""
    projection = ", ".join(col for col, _ in spec.columns)
    sql = (
        f"SELECT {projection} "
        f"FROM `{project}.{dataset}.{spec.table_name}` "
        f"FOR SYSTEM_TIME AS OF @snapshot_ts "
        f"ORDER BY {spec.order_by}"
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("snapshot_ts", "TIMESTAMP", snapshot_ts)]
    )
    return list(client.query(sql, job_config=job_config).result())


def _get_field(row: Any, field: str) -> Any:
    return row[field] if isinstance(row, dict) else getattr(row, field)


def _require_unique_keys(rows: Iterable[Any], fields: tuple[str, ...], label: str) -> set[Any]:
    """Verify uniqueness on key field(s) and return the observed set of values."""
    seen: set[Any] = set()
    for row in rows:
        val = _get_field(row, fields[0]) if len(fields) == 1 else tuple(_get_field(row, f) for f in fields)
        if val is None or (isinstance(val, tuple) and any(v is None for v in val)):
            raise AssertionError(f"Null key in {label} ({fields}): {val!r}")
        if val in seen:
            raise AssertionError(f"Duplicate key in {label} ({fields}): {val!r}")
        seen.add(val)
    return seen


def validate_mart_data_closure(mart_rows: dict[str, list[Any]]) -> None:
    """Enforce non-emptiness, PK uniqueness, FK integrity, and exact Decimal closure across exported marts."""
    for spec in MART_SPECS:
        rows = mart_rows.get(spec.table_name, [])
        if not rows:
            raise AssertionError(f"Mart {spec.table_name} returned zero rows")

    students = mart_rows["dim_students"]
    courses = mart_rows["dim_courses"]
    enrollments = mart_rows["fct_enrollments"]
    leads = mart_rows["fct_lead_conversion"]
    reconciliation = mart_rows["fct_revenue_reconciliation"]

    student_sks = _require_unique_keys(students, ("student_sk",), "dim_students")
    _require_unique_keys(students, ("student_id",), "dim_students")
    course_sks = _require_unique_keys(courses, ("course_sk",), "dim_courses")
    _require_unique_keys(courses, ("course_id",), "dim_courses")
    _require_unique_keys(enrollments, ("enrollment_sk",), "fct_enrollments")
    _require_unique_keys(enrollments, ("enrollment_id",), "fct_enrollments")
    _require_unique_keys(leads, ("lead_cohort_sk",), "fct_lead_conversion")
    _require_unique_keys(leads, ("lead_created_month_utc", "acquisition_channel"), "fct_lead_conversion")
    _require_unique_keys(reconciliation, ("reconciliation_sk",), "fct_revenue_reconciliation")
    _require_unique_keys(
        reconciliation,
        ("reconciliation_month_utc", "course_track"),
        "fct_revenue_reconciliation",
    )

    missing_students = {_get_field(r, "student_sk") for r in enrollments} - student_sks
    if missing_students:
        raise AssertionError(f"Orphan student_sk values in fct_enrollments: {sorted(missing_students)[:5]}")
    missing_courses = {_get_field(r, "course_sk") for r in enrollments} - course_sks
    if missing_courses:
        raise AssertionError(f"Orphan course_sk values in fct_enrollments: {sorted(missing_courses)[:5]}")

    enr_count = len(enrollments)
    rec_enr_count = sum(int(_get_field(r, "new_enrollments")) for r in reconciliation)
    if enr_count != rec_enr_count:
        raise AssertionError(f"Enrollment count mismatch: fct_enrollments={enr_count}, rec={rec_enr_count}")

    stu_tuition = sum((exact_decimal(_get_field(r, "lifetime_list_tuition_usd")) for r in students), Decimal("0"))
    enr_tuition = sum((exact_decimal(_get_field(r, "list_tuition_usd")) for r in enrollments), Decimal("0"))
    rec_tuition = sum((exact_decimal(_get_field(r, "list_tuition_usd")) for r in reconciliation), Decimal("0"))
    if not (stu_tuition == enr_tuition == rec_tuition):
        raise AssertionError(
            f"List tuition mismatch across marts: students={stu_tuition}, enrollments={enr_tuition}, rec={rec_tuition}"
        )

    stu_cash = sum((exact_decimal(_get_field(r, "lifetime_net_cash_usd")) for r in students), Decimal("0"))
    enr_cash = sum((exact_decimal(_get_field(r, "lifetime_net_cash_usd")) for r in enrollments), Decimal("0"))
    if stu_cash != enr_cash:
        raise AssertionError(f"Net cash mismatch: dim_students={stu_cash}, fct_enrollments={enr_cash}")

    rec_cash = sum((exact_decimal(_get_field(r, "net_cash_usd")) for r in reconciliation), Decimal("0"))
    rec_orphan_cash = sum((exact_decimal(_get_field(r, "orphan_refund_usd")) for r in reconciliation), Decimal("0"))
    if rec_cash != enr_cash + rec_orphan_cash:
        raise AssertionError(
            f"Reconciliation cash mismatch: rec={rec_cash}, enr+orphan={enr_cash + rec_orphan_cash}"
        )

    net_tz_shift = sum(
        (exact_decimal(_get_field(r, "local_minus_utc_tuition_usd")) for r in reconciliation), Decimal("0")
    )
    if net_tz_shift != Decimal("0"):
        raise AssertionError(f"Local-vs-UTC timezone shift does not sum to zero: {net_tz_shift}")

    for row in reconciliation:
        residual = exact_decimal(_get_field(row, "bridge_residual_usd"))
        if abs(residual) > Decimal("0.01"):
            raise AssertionError(
                f"Bridge residual exceeds $0.01 on {( _get_field(row, 'reconciliation_month_utc'), _get_field(row, 'course_track') )}: {residual}"
            )

    converted_students = sum(1 for r in students if _get_field(r, "first_converted_lead_id") is not None)
    newly_acquired = sum(int(_get_field(r, "newly_acquired_student_count")) for r in leads)
    if converted_students != newly_acquired:
        raise AssertionError(
            f"Converted student tie-out failed: dim_students={converted_students}, fct_lead_conversion={newly_acquired}"
        )


def _write_csv_with_digest(
    path: Path,
    headers: Iterable[str],
    rows: Iterable[list[str]],
) -> tuple[int, str]:
    """Write UTF-8 LF CSV rows and return `(data_row_count, sha256_hex)`."""
    row_count = 0
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(list(headers))
        for row in rows:
            writer.writerow(row)
            row_count += 1

    digest = hashlib.sha256()
    with path.open("rb") as bin_handle:
        for chunk in iter(lambda: bin_handle.read(65536), b""):
            digest.update(chunk)
    return row_count, digest.hexdigest()


def run_export(
    output_root: Path = DEFAULT_OUTPUT_ROOT,
    dbt_target_dir: Path | None = None,
    project: str = DEFAULT_PROJECT,
    dataset: str = ANALYTICS_DATASET,
    expected_target: str = "dev",
    strict_tests: bool = True,
    require_ci_provenance: bool = True,
    fetch_latest_ci: bool = False,
    github_run_id: str | None = None,
    github_repo: str = DEFAULT_GITHUB_REPO,
    client: bigquery.Client | None = None,
    gh_runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    after_stage_hook: Callable[[Path], None] | None = None,
    cleanup_warnings_out: list[str] | None = None,
) -> dict[str, Any]:
    """Export all 5 marts + `dbt_run_summary.csv` atomically to a versioned folder and update `latest`."""
    should_fetch_ci = fetch_latest_ci or (github_run_id is not None)
    if require_ci_provenance or should_fetch_ci:
        github_repo = _validate_github_repo_slug(github_repo)
    if should_fetch_ci and not require_ci_provenance:
        raise ValueError("Cannot combine --fetch-latest-ci or --github-run-id with --allow-local-dbt-run")
    if should_fetch_ci and dbt_target_dir is not None:
        raise ValueError("Cannot combine --dbt-target-dir with --fetch-latest-ci or --github-run-id")

    latest_link = output_root / "latest"
    if latest_link.exists() and not latest_link.is_symlink():
        raise RuntimeError(f"Pre-flight failed: {latest_link} exists and is not a symlink")

    if should_fetch_ci:
        with tempfile.TemporaryDirectory() as tmp_ci_root:
            ci_dir = fetch_latest_ci_artifacts(
                dest_dir=Path(tmp_ci_root) / "ci_artifacts",
                repo=github_repo,
                run_id=github_run_id,
                runner=gh_runner,
            )
            dbt_summary = validate_dbt_run_summary(
                dbt_target_dir=ci_dir,
                expected_target=expected_target,
                strict_tests=strict_tests,
                project=project,
                dataset=dataset,
                require_ci_provenance=True,
                expected_github_repo=github_repo,
            )
    else:
        resolved_target_dir = dbt_target_dir if dbt_target_dir is not None else DEFAULT_DBT_TARGET_DIR
        dbt_summary = validate_dbt_run_summary(
            dbt_target_dir=resolved_target_dir,
            expected_target=expected_target,
            strict_tests=strict_tests,
            project=project,
            dataset=dataset,
            require_ci_provenance=require_ci_provenance,
            expected_github_repo=github_repo,
        )

    bq_client = client if client is not None else build_client()
    snapshot_ts = _fetch_snapshot_timestamp(bq_client)
    _verify_mart_freshness(
        client=bq_client,
        project=project,
        dataset=dataset,
        snapshot_ts=snapshot_ts,
        dbt_generated_at_utc=dbt_summary.generated_at_utc,
    )

    mart_rows = {
        spec.table_name: _query_mart_rows(bq_client, project, dataset, spec, snapshot_ts)
        for spec in MART_SPECS
    }
    validate_mart_data_closure(mart_rows)

    exported_at = datetime.now(UTC)
    export_id = f"{exported_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    output_root.mkdir(parents=True, exist_ok=True)
    staging_dir = output_root / f".staging_{export_id}"
    version_dir = output_root / export_id
    tmp_link = output_root / f".latest_tmp_{uuid.uuid4().hex[:8]}"

    staging_dir.mkdir(parents=False, exist_ok=False)
    owns_staging_dir = True
    owns_version_dir = False
    owns_tmp_link = False
    published = False

    def _warn_cleanup(msg: str) -> None:
        print(f"WARNING: {msg}", file=sys.stderr)
        if cleanup_warnings_out is not None:
            cleanup_warnings_out.append(msg)

    try:
        files_manifest: dict[str, dict[str, Any]] = {}
        for spec in MART_SPECS:
            headers = [col for col, _ in spec.columns]
            serialized_rows = (
                [serialize_value(_get_field(row, col), col_type) for col, col_type in spec.columns]
                for row in mart_rows[spec.table_name]
            )
            row_count, sha256_hex = _write_csv_with_digest(
                staging_dir / spec.csv_filename,
                headers,
                serialized_rows,
            )
            files_manifest[spec.csv_filename] = {
                "rows": row_count,
                "columns": headers,
                "sha256": sha256_hex,
            }

        summary_count, summary_sha = _write_csv_with_digest(
            staging_dir / "dbt_run_summary.csv",
            DBT_SUMMARY_COLUMNS,
            [dbt_summary.as_csv_row()],
        )
        files_manifest["dbt_run_summary.csv"] = {
            "rows": summary_count,
            "columns": list(DBT_SUMMARY_COLUMNS),
            "sha256": summary_sha,
        }

        xlsx_meta = write_xlsx_bundle(
            staging_dir,
            staging_dir / XLSX_FILENAME,
            ALL_TABLEAU_SHEET_SPECS,
        )

        manifest_payload: dict[str, Any] = {
            "export_id": export_id,
            "exported_at_utc": _format_utc_iso(exported_at),
            "snapshot_timestamp_utc": _format_utc_iso(snapshot_ts),
            "run_source": dbt_summary.run_source,
            "github_run_id": dbt_summary.github_run_id,
            "github_sha": dbt_summary.github_sha,
            "dbt_invocation_id": dbt_summary.dbt_invocation_id,
            "dbt_run_generated_at_utc": dbt_summary.dbt_run_generated_at_utc,
            "last_ci_run_at_utc": dbt_summary.last_ci_run_at_utc,
            "last_ci_run_date_utc": dbt_summary.last_ci_run_date_utc,
            "target_name": dbt_summary.target_name,
            "project": project,
            "dataset": dataset,
            "files": files_manifest,
            "xlsx_workbook": xlsx_meta,
        }
        (staging_dir / "export_manifest.json").write_text(
            json.dumps(manifest_payload, indent=2) + "\n",
            encoding="utf-8",
        )

        if after_stage_hook is not None:
            after_stage_hook(staging_dir)

        os.rename(staging_dir, version_dir)
        owns_staging_dir = False
        owns_version_dir = True

        os.symlink(export_id, tmp_link)
        owns_tmp_link = True
        os.replace(tmp_link, latest_link)
        owns_tmp_link = False
        published = True
        return {
            **manifest_payload,
            "export_dir": str(version_dir),
            "latest_symlink": str(latest_link),
        }
    except Exception:
        if owns_version_dir and not published:
            try:
                shutil.rmtree(version_dir)
            except OSError as exc:
                _warn_cleanup(f"Failed to roll back unpublished version directory {version_dir}: {exc}")
        raise
    finally:
        if owns_tmp_link and (tmp_link.is_symlink() or tmp_link.exists()):
            try:
                tmp_link.unlink()
            except OSError as exc:
                _warn_cleanup(f"Failed to remove temporary symlink {tmp_link}: {exc}")
        if owns_staging_dir and staging_dir.exists():
            try:
                shutil.rmtree(staging_dir)
            except OSError as exc:
                _warn_cleanup(f"Failed to remove staging directory {staging_dir}: {exc}")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export reconciled BigQuery marts to versioned CSVs for Tableau Public.")
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument("--dbt-target-dir", type=Path, default=None)
    parser.add_argument("--project", type=str, default=DEFAULT_PROJECT)
    parser.add_argument("--dataset", type=str, default=ANALYTICS_DATASET)
    parser.add_argument("--expected-target", type=str, default="dev")
    parser.add_argument(
        "--fetch-latest-ci",
        action="store_true",
        help="Download the latest successful main push/workflow_dispatch dbt-dev-test-artifacts bundle.",
    )
    parser.add_argument(
        "--github-run-id",
        type=str,
        default=None,
        help="Fetch and export a specific successful main push/workflow_dispatch GitHub Actions run ID.",
    )
    parser.add_argument("--github-repo", type=str, default=DEFAULT_GITHUB_REPO)
    parser.add_argument(
        "--allow-local-dbt-run",
        action="store_true",
        help="Allow exporting with local dbt artifacts (leaves github_run_id and last_ci_run_* blank).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    result = run_export(
        output_root=args.output_root,
        dbt_target_dir=args.dbt_target_dir,
        project=args.project,
        dataset=args.dataset,
        expected_target=args.expected_target,
        require_ci_provenance=not args.allow_local_dbt_run,
        fetch_latest_ci=args.fetch_latest_ci,
        github_run_id=args.github_run_id,
        github_repo=args.github_repo,
    )
    print(f"Exported version {result['export_id']} -> {result['latest_symlink']}")
    for filename, meta in result["files"].items():
        print(f"  - {filename}: {meta['rows']:,} rows (sha256={meta['sha256'][:12]}...)")
    xlsx_meta = result["xlsx_workbook"]
    print(
        f"  - {xlsx_meta['filename']}: {xlsx_meta['total_rows']:,} rows across "
        f"{len(xlsx_meta['sheets'])} sheets ({xlsx_meta['size_bytes'] / (1024 * 1024):.2f} MB, "
        f"sha256={xlsx_meta['sha256'][:12]}...)"
    )


if __name__ == "__main__":
    main()
