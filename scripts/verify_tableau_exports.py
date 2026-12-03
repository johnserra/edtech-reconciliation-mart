"""Offline and live verification suite for CI workflows, helpers, Tableau specs, and exports."""

from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.metadata as importlib_metadata
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
import zipfile
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from google.api_core.exceptions import Conflict
from google.cloud import bigquery

import ci_bigquery_fixture_dataset as ci_helper
import export_marts_for_tableau as exporter
import xlsx_exporter

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "dbt_ci.yml"
REQUIREMENTS_PATH = REPO_ROOT / "requirements.txt"
TABLEAU_SPEC_PATH = REPO_ROOT / "tableau" / "TABLEAU_WORKBOOK_SPEC.md"
INJECTED_MANIFEST_PATH = REPO_ROOT / "docs" / "injected_defects_manifest.json"
DEFAULT_SHA = "a" * 40


class _FakeQueryJob:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def result(self) -> list[dict[str, Any]]:
        return self._rows


class _FakeTable:
    def __init__(
        self,
        *,
        project: str,
        dataset_id: str,
        table_id: str,
        modified: datetime,
        table_type: str = "TABLE",
    ) -> None:
        self.project = project
        self.dataset_id = dataset_id
        self.table_id = table_id
        self.modified = modified
        self.table_type = table_type


class FakeExportBigQueryClient:
    """Deterministic in-memory BigQuery client for exporter regression checks."""

    def __init__(
        self,
        snapshot_ts: datetime,
        table_modified: datetime,
        table_rows: dict[str, list[dict[str, Any]]],
        *,
        project: str = "fake-project",
        table_identity_override: tuple[str, str, str] | None = None,
    ) -> None:
        self.project = project
        self._snapshot_ts = snapshot_ts
        self._table_modified = table_modified
        self._table_rows = table_rows
        self._table_identity_override = table_identity_override

    def get_table(self, table_ref: str) -> _FakeTable:
        if self._table_identity_override is not None:
            proj, ds, tbl = self._table_identity_override
        else:
            proj, ds, tbl = table_ref.split(".")
        return _FakeTable(
            project=proj,
            dataset_id=ds,
            table_id=tbl,
            modified=self._table_modified,
        )

    def query(self, sql: str, job_config: Any = None) -> _FakeQueryJob:
        if "SELECT CURRENT_TIMESTAMP() AS snapshot_ts" in sql:
            return _FakeQueryJob([{"snapshot_ts": self._snapshot_ts}])
        for table_name, rows in self._table_rows.items():
            if f".{table_name}`" in sql:
                return _FakeQueryJob(rows)
        raise AssertionError(f"Unexpected BigQuery SQL query: {sql}")


class FakeCiBigQueryClient:
    """In-memory BigQuery client recording dataset creation/deletion calls."""

    def __init__(self, conflict_on_create: bool = False) -> None:
        self.project = "johnserra"
        self.conflict_on_create = conflict_on_create
        self.created_datasets: list[tuple[str, bool, int | None]] = []
        self.deleted_datasets: list[tuple[str, bool, bool]] = []

    def create_dataset(self, dataset: bigquery.Dataset, exists_ok: bool = False) -> bigquery.Dataset:
        if self.conflict_on_create:
            raise Conflict(f"Dataset {dataset.dataset_id} already exists")
        self.created_datasets.append((dataset.dataset_id, exists_ok, dataset.default_table_expiration_ms))
        return dataset

    def delete_dataset(
        self,
        dataset_ref: str,
        delete_contents: bool = False,
        not_found_ok: bool = False,
    ) -> None:
        self.deleted_datasets.append((dataset_ref, delete_contents, not_found_ok))


def _write_fake_dbt_artifacts(
    target_dir: Path,
    *,
    command: str = "build",
    target_name: str = "dev",
    project: str = "fake-project",
    dataset: str = exporter.ANALYTICS_DATASET,
    rr_invocation: str = "inv-123",
    mf_invocation: str = "inv-123",
    generated_at: str = "2026-12-03T05:00:00Z",
    select_arg: list[str] | None = None,
    exclude_arg: list[str] | None = None,
    drop_second_test: bool = False,
    second_test_status: str = "pass",
    alias_overrides: dict[str, str] | None = None,
    relation_overrides: dict[str, str] | None = None,
    write_ci_metadata: bool = True,
    ci_repository: str = exporter.DEFAULT_GITHUB_REPO,
    ci_ref: str = exporter.DEFAULT_GITHUB_REF,
    ci_run_id: str = "123456789",
    ci_run_attempt: str = "1",
    ci_sha: str = DEFAULT_SHA,
    ci_invocation_id: str | None = None,
    ci_completed_at_utc: str | None = None,
    ci_event_name: str = "push",
) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    alias_overrides = alias_overrides or {}
    relation_overrides = relation_overrides or {}

    nodes: dict[str, Any] = {}
    results: list[dict[str, Any]] = []
    for spec in exporter.MART_SPECS:
        alias = alias_overrides.get(spec.table_name, spec.table_name)
        relation_name = relation_overrides.get(
            spec.table_name,
            f"`{project}`.`{dataset}`.`{alias}`",
        )
        uid = f"model.edtech_reconciliation_mart.{spec.table_name}"
        nodes[uid] = {
            "resource_type": "model",
            "package_name": "edtech_reconciliation_mart",
            "name": spec.table_name,
            "database": project,
            "schema": dataset,
            "alias": alias,
            "relation_name": relation_name,
            "config": {"enabled": True},
        }
        if command == "build":
            results.append({"unique_id": uid, "status": "success"})

    nodes["test.edtech_reconciliation_mart.t1"] = {"resource_type": "test", "config": {"enabled": True}}
    nodes["test.edtech_reconciliation_mart.t2"] = {"resource_type": "test", "config": {"enabled": True}}
    results.append({"unique_id": "test.edtech_reconciliation_mart.t1", "status": "pass"})
    if not drop_second_test:
        results.append({"unique_id": "test.edtech_reconciliation_mart.t2", "status": second_test_status})
    results.append({"unique_id": "unit_test.edtech_reconciliation_mart.ut1", "status": "pass"})

    manifest = {
        "metadata": {"invocation_id": mf_invocation, "dbt_version": "1.12.8"},
        "nodes": nodes,
        "unit_tests": {
            "unit_test.edtech_reconciliation_mart.ut1": {"config": {"enabled": True}},
        },
    }
    run_results = {
        "metadata": {
            "invocation_id": rr_invocation,
            "dbt_version": "1.12.8",
            "generated_at": generated_at,
        },
        "args": {
            "which": command,
            "target": target_name,
            "select": select_arg or [],
            "exclude": exclude_arg if exclude_arg is not None else ["resource_type:seed"],
        },
        "results": results,
    }
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (target_dir / "run_results.json").write_text(json.dumps(run_results), encoding="utf-8")

    if write_ci_metadata:
        ci_meta = {
            "github_repository": ci_repository,
            "github_workflow": exporter.DEFAULT_GITHUB_WORKFLOW,
            "github_run_id": ci_run_id,
            "github_run_attempt": ci_run_attempt,
            "github_sha": ci_sha,
            "github_ref": ci_ref,
            "github_event_name": ci_event_name,
            "dbt_invocation_id": ci_invocation_id if ci_invocation_id is not None else rr_invocation,
            "ci_completed_at_utc": ci_completed_at_utc if ci_completed_at_utc is not None else generated_at,
        }
        (target_dir / "ci_run_metadata.json").write_text(json.dumps(ci_meta), encoding="utf-8")


def _sample_mart_rows() -> dict[str, list[dict[str, Any]]]:
    ts = datetime(2025, 1, 15, 12, 0, 0, tzinfo=UTC)
    dt_local = datetime(2025, 1, 15, 14, 0, 0)
    d_day = date(2025, 1, 15)
    d_month = date(2025, 1, 1)
    return {
        "dim_students": [
            {
                "student_sk": "stu-sk-1",
                "student_id": "STU_1",
                "first_converted_lead_id": "LEAD_1",
                "acquisition_channel": "Referral",
                "first_converted_at_utc": ts,
                "attributed_acquisition_cost_usd": Decimal("25.00"),
                "enrollment_count": 1,
                "active_enrollment_count": 1,
                "completed_enrollment_count": 0,
                "first_enrolled_at_utc": ts,
                "latest_enrolled_at_utc": ts,
                "lifetime_list_tuition_usd": Decimal("1000.00"),
                "lifetime_net_cash_usd": Decimal("500.00"),
            }
        ],
        "dim_courses": [
            {
                "course_sk": "crs-sk-1",
                "course_id": "C01",
                "course_track": "Data Analytics",
                "total_lessons": 20,
                "min_list_tuition_usd": Decimal("1000.00"),
                "max_list_tuition_usd": Decimal("1000.00"),
                "total_enrollments": 1,
            }
        ],
        "fct_enrollments": [
            {
                "enrollment_sk": "enr-sk-1",
                "enrollment_id": "ENR_1",
                "student_sk": "stu-sk-1",
                "student_id": "STU_1",
                "course_sk": "crs-sk-1",
                "course_id": "C01",
                "course_track": "Data Analytics",
                "cohort_id": "2025-Q1-A",
                "enrolled_at_local": "2025-01-15 14:00:00",
                "timezone_name": "Europe/Istanbul",
                "enrolled_datetime_local": dt_local,
                "enrolled_month_local": d_month,
                "enrolled_at_utc": ts,
                "enrolled_date_utc": d_day,
                "enrolled_month_utc": d_month,
                "list_tuition_usd": Decimal("1000.00"),
                "enrollment_status": "active",
                "is_current_active": True,
                "is_completed": False,
                "lessons_completed": 5,
                "total_lessons": 20,
                "lesson_completion_pct": Decimal("0.2500"),
                "updated_at_utc": ts,
                "billing_event_count": 2,
                "payment_event_count": 1,
                "excess_delivery_count": 0,
                "gross_invoiced_usd": Decimal("1000.00"),
                "discount_usd": Decimal("-0.00"),
                "gross_paid_usd": Decimal("500.00"),
                "refund_usd": Decimal("0.00"),
                "chargeback_usd": Decimal("0.00"),
                "unpaid_balance_usd": Decimal("500.00"),
                "lifetime_net_cash_usd": Decimal("500.00"),
                "first_billing_event_at_utc": ts,
                "last_billing_event_at_utc": ts,
            }
        ],
        "fct_lead_conversion": [
            {
                "lead_cohort_sk": "lc-sk-1",
                "lead_created_month_utc": d_month,
                "acquisition_channel": "Referral",
                "lead_count": 2,
                "converted_lead_count": 1,
                "newly_acquired_student_count": 1,
                "total_acquisition_cost_usd": Decimal("25.00"),
                "lead_conversion_rate": Decimal("0.5"),
                "cac_per_new_student_usd": Decimal("25.0"),
            }
        ],
        "fct_revenue_reconciliation": [
            {
                "reconciliation_sk": "rec-sk-1",
                "reconciliation_month_utc": d_month,
                "course_track": "Data Analytics",
                "new_enrollments": 1,
                "naive_join_tuition_usd": Decimal("1000.00"),
                "list_tuition_usd": Decimal("1000.00"),
                "installment_fanout_overstatement_usd": Decimal("0.00"),
                "local_tuition_usd": Decimal("1000.00"),
                "gross_invoiced_usd": Decimal("1000.00"),
                "discount_usd": Decimal("0.00"),
                "gross_paid_usd": Decimal("500.00"),
                "unpaid_change_usd": Decimal("500.00"),
                "refund_usd": Decimal("0.00"),
                "chargeback_usd": Decimal("0.00"),
                "net_cash_usd": Decimal("500.00"),
                "local_minus_utc_tuition_usd": Decimal("0.00"),
                "bridge_predicted_cash_usd": Decimal("500.00"),
                "bridge_residual_usd": Decimal("0.00"),
                "orphan_event_count": 0,
                "orphan_refund_usd": Decimal("0.00"),
                "excess_delivery_count": 0,
                "reconciliation_status": "variance_explained",
            },
            {
                "reconciliation_sk": "rec-sk-2",
                "reconciliation_month_utc": d_month,
                "course_track": "Unassigned",
                "new_enrollments": 0,
                "naive_join_tuition_usd": Decimal("0.00"),
                "list_tuition_usd": Decimal("0.00"),
                "installment_fanout_overstatement_usd": Decimal("0.00"),
                "local_tuition_usd": Decimal("0.00"),
                "gross_invoiced_usd": Decimal("0.00"),
                "discount_usd": Decimal("0.00"),
                "gross_paid_usd": Decimal("0.00"),
                "unpaid_change_usd": Decimal("0.00"),
                "refund_usd": Decimal("-15.00"),
                "chargeback_usd": Decimal("0.00"),
                "net_cash_usd": Decimal("-15.00"),
                "local_minus_utc_tuition_usd": Decimal("0.00"),
                "bridge_predicted_cash_usd": Decimal("-15.00"),
                "bridge_residual_usd": Decimal("0.00"),
                "orphan_event_count": 1,
                "orphan_refund_usd": Decimal("-15.00"),
                "excess_delivery_count": 0,
                "reconciliation_status": "action_required",
            },
        ],
    }


def _expect_raises(fn: Any, exc_type: type[Exception], label: str) -> Exception:
    try:
        fn()
    except exc_type as exc:
        return exc
    raise AssertionError(f"Expected {exc_type.__name__} for {label}, but no exception was raised")


def test_workflow_and_requirements_offline() -> None:
    """Verify CI workflow pip cache configuration matches pinned requirements.txt and retains test artifacts."""
    assert REQUIREMENTS_PATH.is_file(), f"Missing {REQUIREMENTS_PATH}"
    req_lines = [
        line.strip()
        for line in REQUIREMENTS_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert len(req_lines) >= 6, f"Unexpected requirements.txt entries: {req_lines}"
    for line in req_lines:
        assert "==" in line, f"Expected exact pin in requirements.txt, got {line!r}"
        pkg, expected_ver = line.split("==", 1)
        installed_ver = importlib_metadata.version(pkg)
        assert installed_ver == expected_ver, f"{pkg}: installed={installed_ver}, pinned={expected_ver}"

    workflow = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert workflow.get("env", {}).get("GCP_PROJECT_ID") == "${{ vars.GCP_PROJECT_ID || 'johnserra' }}"
    steps = workflow["jobs"]["validate"]["steps"]

    setup_python_steps = [s for s in steps if s.get("uses", "").startswith("actions/setup-python@")]
    assert len(setup_python_steps) == 1
    cache_cfg = setup_python_steps[0].get("with", {})
    assert cache_cfg.get("cache") == "pip"
    dep_path = cache_cfg.get("cache-dependency-path")
    assert dep_path == "requirements.txt", f"Invalid cache-dependency-path: {dep_path!r}"
    assert (REPO_ROOT / dep_path).is_file()

    install_steps = [s for s in steps if "pip install" in s.get("run", "")]
    assert len(install_steps) == 1 and "pip install -r requirements.txt" in install_steps[0]["run"]

    stage_art_steps = [s for s in steps if "stage-ci-artifacts" in s.get("run", "")]
    assert len(stage_art_steps) == 1
    upload_art_steps = [s for s in steps if s.get("uses", "").startswith("actions/upload-artifact@")]
    assert len(upload_art_steps) == 1
    assert upload_art_steps[0]["with"]["name"] == exporter.DEFAULT_CI_ARTIFACT_NAME
    assert upload_art_steps[0]["with"]["if-no-files-found"] == "error"
    assert upload_art_steps[0]["with"].get("overwrite") is True

    print("[PASS] Workflow & requirements.txt pip cache + artifact retention checks")


def test_dbt_artifact_validation_offline() -> None:
    """Verify strict dbt manifest relation binding, test coverage, and CI provenance rules."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        valid_dir = root / "valid_build"
        _write_fake_dbt_artifacts(valid_dir)
        summary = exporter.validate_dbt_run_summary(valid_dir, project="fake-project")
        assert summary.total_tests == 3 and summary.passed_tests == 3
        assert summary.test_pass_rate == "1.000000"
        assert summary.run_source == "github_actions"
        assert summary.github_run_id == "123456789"
        assert summary.last_ci_run_date_utc == "2026-12-03"

        # Local run rejected by default, allowed with blank CI fields when opted in
        local_dir = root / "local_only"
        _write_fake_dbt_artifacts(local_dir, write_ci_metadata=False)
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(local_dir, project="fake-project", require_ci_provenance=True),
            FileNotFoundError,
            "missing ci_run_metadata.json by default",
        )
        local_summary = exporter.validate_dbt_run_summary(
            local_dir,
            project="fake-project",
            require_ci_provenance=False,
        )
        assert local_summary.run_source == "local"
        assert local_summary.github_run_id == ""
        assert local_summary.github_sha == ""
        assert local_summary.last_ci_run_at_utc == ""
        assert local_summary.last_ci_run_date_utc == ""
        assert local_summary.dbt_run_generated_at_utc == "2026-12-03T05:00:00Z"

        # Tampered CI metadata checks
        bad_ci_repo = root / "bad_ci_repo"
        _write_fake_dbt_artifacts(bad_ci_repo, ci_repository="someone-else/fork")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(bad_ci_repo, project="fake-project"),
            AssertionError,
            "wrong ci repository",
        )

        bad_ci_ref = root / "bad_ci_ref"
        _write_fake_dbt_artifacts(bad_ci_ref, ci_ref="refs/heads/feature")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(bad_ci_ref, project="fake-project"),
            AssertionError,
            "non-main ci ref",
        )

        bad_ci_event = root / "bad_ci_event"
        _write_fake_dbt_artifacts(bad_ci_event, ci_event_name="pull_request")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(bad_ci_event, project="fake-project"),
            AssertionError,
            "pull_request ci event rejected",
        )

        bad_ci_inv = root / "bad_ci_inv"
        _write_fake_dbt_artifacts(bad_ci_inv, ci_invocation_id="other-inv")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(bad_ci_inv, project="fake-project"),
            AssertionError,
            "ci invocation_id mismatch",
        )

        bad_ci_ts = root / "bad_ci_ts"
        _write_fake_dbt_artifacts(bad_ci_ts, ci_completed_at_utc="2026-12-03T06:00:00Z")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(bad_ci_ts, project="fake-project"),
            AssertionError,
            "ci timestamp mismatch",
        )

        # Manifest relation binding checks
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(valid_dir, project="other-project"),
            AssertionError,
            "project mismatch against manifest",
        )
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(valid_dir, project="fake-project", dataset="backup_edtech"),
            AssertionError,
            "dataset mismatch against manifest",
        )
        bad_alias_dir = root / "bad_alias"
        _write_fake_dbt_artifacts(bad_alias_dir, alias_overrides={"dim_students": "dim_students_v2"})
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(bad_alias_dir, project="fake-project"),
            AssertionError,
            "alias mismatch against manifest",
        )
        bad_rel_dir = root / "bad_rel"
        _write_fake_dbt_artifacts(bad_rel_dir, relation_overrides={"fct_enrollments": "`fake-project`.`other`.`fct_enrollments`"})
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(bad_rel_dir, project="fake-project"),
            AssertionError,
            "relation_name mismatch against manifest",
        )

        docs_dir = root / "docs_cmd"
        _write_fake_dbt_artifacts(docs_dir, command="generate", second_test_status="success")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(docs_dir, project="fake-project"),
            AssertionError,
            "docs generate command",
        )

        fixture_dir = root / "fixture_tgt"
        _write_fake_dbt_artifacts(fixture_dir, target_name="fixture")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(fixture_dir, project="fake-project"),
            AssertionError,
            "wrong target",
        )

        mismatch_dir = root / "mismatch_inv"
        _write_fake_dbt_artifacts(mismatch_dir, rr_invocation="inv-a", mf_invocation="inv-b")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(mismatch_dir, project="fake-project"),
            AssertionError,
            "invocation mismatch",
        )

        select_dir = root / "partial_select"
        _write_fake_dbt_artifacts(select_dir, select_arg=["fct_enrollments"])
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(select_dir, project="fake-project"),
            AssertionError,
            "partial select",
        )

        missing_test_dir = root / "missing_test"
        _write_fake_dbt_artifacts(missing_test_dir, drop_second_test=True)
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(missing_test_dir, project="fake-project"),
            AssertionError,
            "missing test",
        )

        failed_dir = root / "failed_test"
        _write_fake_dbt_artifacts(failed_dir, second_test_status="fail")
        _expect_raises(
            lambda: exporter.validate_dbt_run_summary(failed_dir, project="fake-project"),
            AssertionError,
            "failed test",
        )

        # Verify fractional pass rate never rounds up to 1.000000 when a test fails
        huge_dir = root / "huge_fail"
        _write_fake_dbt_artifacts(huge_dir, write_ci_metadata=False)
        huge_manifest = json.loads((huge_dir / "manifest.json").read_text(encoding="utf-8"))
        for i in range(10000):
            huge_manifest["nodes"][f"test.edtech_reconciliation_mart.extra_{i}"] = {
                "resource_type": "test",
                "config": {"enabled": True},
            }
        huge_results = [
            {"unique_id": uid, "status": "success"}
            for uid, node in huge_manifest["nodes"].items()
            if node["resource_type"] == "model"
        ]
        huge_results.append({"unique_id": "test.edtech_reconciliation_mart.t1", "status": "pass"})
        huge_results.append({"unique_id": "test.edtech_reconciliation_mart.t2", "status": "fail"})
        huge_results.append({"unique_id": "unit_test.edtech_reconciliation_mart.ut1", "status": "pass"})
        for i in range(10000):
            huge_results.append({"unique_id": f"test.edtech_reconciliation_mart.extra_{i}", "status": "pass"})
        (huge_dir / "manifest.json").write_text(json.dumps(huge_manifest), encoding="utf-8")
        (huge_dir / "run_results.json").write_text(
            json.dumps(
                {
                    "metadata": {"invocation_id": "inv-123", "dbt_version": "1.12.8", "generated_at": "2026-12-03T05:00:00Z"},
                    "args": {"which": "build", "target": "dev", "select": [], "exclude": ["resource_type:seed"]},
                    "results": huge_results,
                }
            ),
            encoding="utf-8",
        )
        non_strict = exporter.validate_dbt_run_summary(
            huge_dir,
            project="fake-project",
            strict_tests=False,
            require_ci_provenance=False,
        )
        assert Decimal(non_strict.test_pass_rate) < Decimal("1.000000"), non_strict.test_pass_rate

    print("[PASS] Offline dbt artifact validation, manifest binding & CI provenance checks")


def test_exporter_atomicity_and_freshness_offline() -> None:
    """Verify freshness check, FK/algebraic closure, atomic publish, gh fetch, and finally cleanup."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        target_dir = root / "target"
        _write_fake_dbt_artifacts(target_dir, generated_at="2026-12-03T05:00:00Z")
        exports_root = root / "exports"

        # 1. Stale run_results rejected when mart table modified > generated_at + 5s
        stale_client = FakeExportBigQueryClient(
            snapshot_ts=datetime(2026, 12, 3, 5, 1, 0, tzinfo=UTC),
            table_modified=datetime(2026, 12, 3, 5, 0, 10, tzinfo=UTC),
            table_rows=_sample_mart_rows(),
        )
        _expect_raises(
            lambda: exporter.run_export(
                output_root=exports_root,
                dbt_target_dir=target_dir,
                project="fake-project",
                client=stale_client,
            ),
            AssertionError,
            "stale dbt run_results",
        )

        # 2. Mismatched resolved BigQuery table identity rejected
        wrong_table_client = FakeExportBigQueryClient(
            snapshot_ts=datetime(2026, 12, 3, 5, 1, 0, tzinfo=UTC),
            table_modified=datetime(2026, 12, 3, 4, 59, 55, tzinfo=UTC),
            table_rows=_sample_mart_rows(),
            table_identity_override=("fake-project", "other_dataset", "dim_students"),
        )
        _expect_raises(
            lambda: exporter.run_export(
                output_root=exports_root,
                dbt_target_dir=target_dir,
                project="fake-project",
                client=wrong_table_client,
            ),
            AssertionError,
            "table dataset identity mismatch",
        )

        # 3. Broken FK / algebraic closure rejected before writing exports
        bad_rows = _sample_mart_rows()
        bad_rows["fct_enrollments"][0]["student_sk"] = "missing-sk"
        bad_client = FakeExportBigQueryClient(
            snapshot_ts=datetime(2026, 12, 3, 5, 1, 0, tzinfo=UTC),
            table_modified=datetime(2026, 12, 3, 4, 59, 55, tzinfo=UTC),
            table_rows=bad_rows,
        )
        _expect_raises(
            lambda: exporter.run_export(
                output_root=exports_root,
                dbt_target_dir=target_dir,
                project="fake-project",
                client=bad_client,
            ),
            AssertionError,
            "broken FK closure",
        )
        assert not exports_root.exists() or not any(exports_root.iterdir())

        # 4. Initial valid CI-provenanced publish
        good_client = FakeExportBigQueryClient(
            snapshot_ts=datetime(2026, 12, 3, 5, 1, 0, tzinfo=UTC),
            table_modified=datetime(2026, 12, 3, 4, 59, 55, tzinfo=UTC),
            table_rows=_sample_mart_rows(),
        )
        first = exporter.run_export(
            output_root=exports_root,
            dbt_target_dir=target_dir,
            project="fake-project",
            client=good_client,
        )
        latest_link = exports_root / "latest"
        assert latest_link.is_symlink()
        first_target = os.readlink(latest_link)
        assert first_target == first["export_id"]
        assert first["github_run_id"] == "123456789"
        assert first["run_source"] == "github_actions"

        with (latest_link / "dbt_run_summary.csv").open(encoding="utf-8") as handle:
            summary_csv = list(csv.DictReader(handle))
        assert summary_csv[0]["run_source"] == "github_actions"
        assert summary_csv[0]["github_run_id"] == "123456789"
        assert summary_csv[0]["last_ci_run_date_utc"] == "2026-12-03"

        with (latest_link / "fct_enrollments.csv").open(encoding="utf-8") as handle:
            enr_csv = list(csv.DictReader(handle))
        assert enr_csv[0]["discount_usd"] == "0", enr_csv[0]["discount_usd"]

        # 5. Mid-export failure + failing finally cleanup preserves original exception AND prior `latest`
        warnings: list[str] = []
        original_rmtree = shutil.rmtree

        def _failing_hook(staging_dir: Path) -> None:
            raise RuntimeError("simulated disk full during staging")

        def _broken_rmtree(path: Any, *args: Any, **kwargs: Any) -> None:
            if ".staging_" in str(path):
                raise PermissionError("simulated cleanup failure")
            original_rmtree(path, *args, **kwargs)

        shutil.rmtree = _broken_rmtree  # type: ignore[assignment]
        try:
            caught = _expect_raises(
                lambda: exporter.run_export(
                    output_root=exports_root,
                    dbt_target_dir=target_dir,
                    project="fake-project",
                    client=good_client,
                    after_stage_hook=_failing_hook,
                    cleanup_warnings_out=warnings,
                ),
                RuntimeError,
                "original staging failure with cleanup error",
            )
        finally:
            shutil.rmtree = original_rmtree  # type: ignore[assignment]

        assert "simulated disk full" in str(caught)
        assert len(warnings) == 1 and "simulated cleanup failure" in warnings[0]
        assert os.readlink(latest_link) == first_target

        # 6. Pre-flight rejects non-symlink directory at `latest`
        non_symlink_root = root / "bad_latest_root"
        (non_symlink_root / "latest").mkdir(parents=True)
        _expect_raises(
            lambda: exporter.run_export(
                output_root=non_symlink_root,
                dbt_target_dir=target_dir,
                project="fake-project",
                client=good_client,
            ),
            RuntimeError,
            "non-symlink latest preflight",
        )

        # 7. Mocked fetch_latest_ci_artifacts verifies event-filtered gh run list + download + metadata binding
        dl_dir = root / "gh_download"
        seen_events: list[str] = []

        def _fake_gh_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[:3] == ["gh", "run", "list"]:
                event_filter = cmd[cmd.index("--event") + 1]
                seen_events.append(event_filter)
                assert "--branch" in cmd and cmd[cmd.index("--branch") + 1] == "main"
                assert "--status" in cmd and cmd[cmd.index("--status") + 1] == "success"
                if event_filter == "push":
                    payload = json.dumps(
                        [
                            {
                                "databaseId": 555666777,
                                "headSha": DEFAULT_SHA,
                                "headBranch": "main",
                                "event": "push",
                                "status": "completed",
                                "conclusion": "success",
                                "createdAt": "2026-12-03T05:00:00Z",
                            }
                        ]
                    )
                else:
                    payload = json.dumps([])
                return subprocess.CompletedProcess(cmd, 0, stdout=payload, stderr="")
            if cmd[:2] == ["gh", "api"]:
                payload = {
                    "id": 555666777,
                    "status": "completed",
                    "conclusion": "success",
                    "event": "push",
                    "head_branch": "main",
                    "head_sha": DEFAULT_SHA,
                    "created_at": "2026-12-03T05:00:00Z",
                    "path": ".github/workflows/dbt_ci.yml@refs/heads/main",
                    "run_attempt": 1,
                    "repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
                    "head_repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
                }
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
            if cmd[:3] == ["gh", "run", "download"]:
                dest = Path(cmd[cmd.index("--dir") + 1])
                _write_fake_dbt_artifacts(dest, ci_run_id="555666777", ci_sha=DEFAULT_SHA, ci_event_name="push")
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            raise AssertionError(f"Unexpected command: {cmd}")

        fetched = exporter.fetch_latest_ci_artifacts(dl_dir, runner=_fake_gh_runner)
        assert fetched == dl_dir and (dl_dir / "ci_run_metadata.json").is_file()
        assert seen_events == ["push", "workflow_dispatch"]
        _expect_raises(
            lambda: exporter.fetch_latest_ci_artifacts(dl_dir, runner=_fake_gh_runner),
            FileExistsError,
            "pre-existing fetch destination",
        )

    print("[PASS] Offline exporter atomicity, freshness, gh fetch & cleanup isolation checks")


def test_github_ci_run_selection_offline() -> None:
    """Verify event-filtered auto selection, explicit --github-run-id dispatch/checks, and flag conflicts."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        good_client = FakeExportBigQueryClient(
            snapshot_ts=datetime(2026, 12, 3, 5, 1, 0, tzinfo=UTC),
            table_modified=datetime(2026, 12, 3, 4, 59, 55, tzinfo=UTC),
            table_rows=_sample_mart_rows(),
        )

        # 1. Event-filtered automatic selection compares push vs workflow_dispatch and chooses newest
        def _make_list_runner(
            push_runs: list[dict[str, Any]],
            dispatch_runs: list[dict[str, Any]],
            *,
            workflow_attempt_by_id: dict[str, int] | None = None,
            artifact_attempt_by_id: dict[str, str] | None = None,
        ):
            recorded_list_cmds: list[list[str]] = []
            attempt_map = workflow_attempt_by_id or {}
            art_attempt_map = artifact_attempt_by_id or {}

            def _runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                if cmd[:3] == ["gh", "run", "list"]:
                    recorded_list_cmds.append(list(cmd))
                    assert "--event" in cmd, f"Expected --event filter in {cmd}"
                    event_val = cmd[cmd.index("--event") + 1]
                    assert event_val in exporter.ALLOWED_CI_EVENTS
                    rows = push_runs if event_val == "push" else dispatch_runs
                    return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(rows), stderr="")
                if cmd[:2] == ["gh", "api"]:
                    run_id = cmd[2].rsplit("/", 1)[-1]
                    matched = [r for r in (*push_runs, *dispatch_runs) if str(r["databaseId"]) == run_id]
                    assert matched
                    r0 = matched[0]
                    payload = {
                        "id": int(run_id),
                        "status": r0["status"],
                        "conclusion": r0["conclusion"],
                        "event": r0["event"],
                        "head_branch": r0["headBranch"],
                        "head_sha": r0["headSha"],
                        "created_at": r0["createdAt"],
                        "path": ".github/workflows/dbt_ci.yml@refs/heads/main",
                        "run_attempt": attempt_map.get(run_id, 1),
                        "repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
                        "head_repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
                    }
                    return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
                if cmd[:3] == ["gh", "run", "download"]:
                    run_id = cmd[3]
                    dest = Path(cmd[cmd.index("--dir") + 1])
                    matched = [r for r in (*push_runs, *dispatch_runs) if str(r["databaseId"]) == run_id]
                    assert matched
                    ev = matched[0]["event"]
                    _write_fake_dbt_artifacts(
                        dest,
                        ci_run_id=run_id,
                        ci_sha=DEFAULT_SHA,
                        ci_event_name=ev,
                        ci_run_attempt=art_attempt_map.get(run_id, "1"),
                    )
                    return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
                raise AssertionError(f"Unexpected gh command: {cmd}")

            return _runner, recorded_list_cmds

        push_older = [
            {
                "databaseId": 100,
                "headSha": DEFAULT_SHA,
                "headBranch": "main",
                "event": "push",
                "status": "completed",
                "conclusion": "success",
                "createdAt": "2026-12-03T04:00:00Z",
            }
        ]
        dispatch_newer = [
            {
                "databaseId": 200,
                "headSha": DEFAULT_SHA,
                "headBranch": "main",
                "event": "workflow_dispatch",
                "status": "completed",
                "conclusion": "success",
                "createdAt": "2026-12-03T05:00:00Z",
            }
        ]
        runner_dispatch_wins, list_cmds_a = _make_list_runner(push_older, dispatch_newer)
        out_dispatch = root / "dl_dispatch_wins"
        exporter.fetch_latest_ci_artifacts(out_dispatch, runner=runner_dispatch_wins)
        assert len(list_cmds_a) == 2
        assert json.loads((out_dispatch / "ci_run_metadata.json").read_text())["github_run_id"] == "200"

        push_newer = [{**push_older[0], "databaseId": 300, "createdAt": "2026-12-03T06:00:00Z"}]
        runner_push_wins, _ = _make_list_runner(push_newer, dispatch_newer)
        out_push = root / "dl_push_wins"
        exporter.fetch_latest_ci_artifacts(out_push, runner=runner_push_wins)
        assert json.loads((out_push / "ci_run_metadata.json").read_text())["github_run_id"] == "300"

        runner_dispatch_only, _ = _make_list_runner([], dispatch_newer)
        out_disp_only = root / "dl_dispatch_only"
        exporter.fetch_latest_ci_artifacts(out_disp_only, runner=runner_dispatch_only)
        assert json.loads((out_disp_only / "ci_run_metadata.json").read_text())["github_run_id"] == "200"

        # 2. Explicit --github-run-id WITHOUT --fetch-latest-ci still triggers fetch (never reads decoy local dir)
        decoy_dir = root / "decoy_local_target"
        decoy_dir.mkdir()
        (decoy_dir / "manifest.json").write_text("CORRUPT_DECOY", encoding="utf-8")

        explicit_cmds: list[list[str]] = []

        def _fake_explicit_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            explicit_cmds.append(list(cmd))
            if cmd[:2] == ["gh", "api"]:
                payload = {
                    "id": 777888999,
                    "status": "completed",
                    "conclusion": "success",
                    "event": "push",
                    "head_branch": "main",
                    "head_sha": DEFAULT_SHA,
                    "created_at": "2026-12-03T05:00:00Z",
                    "path": ".github/workflows/dbt_ci.yml@refs/heads/main",
                    "run_attempt": 1,
                    "repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
                    "head_repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
                }
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
            if cmd[:3] == ["gh", "run", "download"]:
                dest = Path(cmd[cmd.index("--dir") + 1])
                _write_fake_dbt_artifacts(
                    dest,
                    ci_run_id="777888999",
                    ci_sha=DEFAULT_SHA,
                    ci_event_name="push",
                )
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            raise AssertionError(f"Unexpected gh command: {cmd}")

        orig_default_target = exporter.DEFAULT_DBT_TARGET_DIR
        exporter.DEFAULT_DBT_TARGET_DIR = decoy_dir
        try:
            explicit_export = exporter.run_export(
                output_root=root / "exports_explicit",
                project="fake-project",
                github_run_id="777888999",
                client=good_client,
                gh_runner=_fake_explicit_runner,
            )
        finally:
            exporter.DEFAULT_DBT_TARGET_DIR = orig_default_target

        assert explicit_export["github_run_id"] == "777888999"
        assert explicit_export["run_source"] == "github_actions"
        assert explicit_cmds[0] == ["gh", "api", f"repos/{exporter.DEFAULT_GITHUB_REPO}/actions/runs/777888999"]
        assert explicit_cmds[1][:4] == ["gh", "run", "download", "777888999"]

        # 3. Explicit --github-run-id rejects ineligible runs BEFORE calling gh run download
        base_api_run = {
            "id": 999111222,
            "status": "completed",
            "conclusion": "success",
            "event": "push",
            "head_branch": "main",
            "head_sha": DEFAULT_SHA,
            "created_at": "2026-12-03T05:00:00Z",
            "path": ".github/workflows/dbt_ci.yml",
            "run_attempt": 1,
            "repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
            "head_repository": {"full_name": exporter.DEFAULT_GITHUB_REPO},
        }
        ineligible_cases = [
            ("failed docs run", {**base_api_run, "conclusion": "failure"}),
            ("in-progress run", {**base_api_run, "status": "in_progress", "conclusion": None}),
            ("pull_request event", {**base_api_run, "event": "pull_request"}),
            ("non-main branch", {**base_api_run, "head_branch": "feature-branch"}),
            ("wrong workflow path", {**base_api_run, "path": ".github/workflows/other.yml"}),
            ("fork head repository", {**base_api_run, "head_repository": {"full_name": "attacker/edtech-reconciliation-mart"}}),
        ]
        for idx, (label, bad_payload) in enumerate(ineligible_cases):
            dest_candidate = root / f"ineligible_{idx}"

            def _rejecting_runner(cmd: list[str], _p: dict[str, Any] = bad_payload, **kwargs: Any) -> subprocess.CompletedProcess[str]:
                if cmd[:2] == ["gh", "api"]:
                    return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(_p), stderr="")
                raise AssertionError(f"gh run download must NOT be called for {label!r}: {cmd}")

            _expect_raises(
                lambda _dc=dest_candidate, _r=_rejecting_runner: exporter.fetch_latest_ci_artifacts(
                    _dc,
                    run_id="999111222",
                    runner=_r,
                ),
                AssertionError,
                label,
            )
            assert not dest_candidate.exists()

        # Unified attempt policy: deploy-only rerun (workflow attempt=2, artifact attempt=1)
        # succeeds identically for BOTH auto (--fetch-latest-ci) and explicit (--github-run-id)
        deploy_rerun_runner, _ = _make_list_runner(
            push_newer,
            [],
            workflow_attempt_by_id={"300": 2},
            artifact_attempt_by_id={"300": "1"},
        )
        deploy_auto_dir = root / "dl_deploy_rerun_auto"
        exporter.fetch_latest_ci_artifacts(deploy_auto_dir, runner=deploy_rerun_runner)
        assert json.loads((deploy_auto_dir / "ci_run_metadata.json").read_text())["github_run_attempt"] == "1"

        deploy_explicit_dir = root / "dl_deploy_rerun_explicit"
        exporter.fetch_latest_ci_artifacts(deploy_explicit_dir, run_id="300", runner=deploy_rerun_runner)
        assert json.loads((deploy_explicit_dir / "ci_run_metadata.json").read_text())["github_run_attempt"] == "1"

        # Impossible forged attempt (workflow attempt=1, artifact attempt=2) rejected consistently
        # and cleaned up in BOTH automatic and explicit modes
        forged_attempt_runner, _ = _make_list_runner(
            push_newer,
            [],
            workflow_attempt_by_id={"300": 1},
            artifact_attempt_by_id={"300": "2"},
        )
        forged_auto_dir = root / "dl_forged_auto"
        _expect_raises(
            lambda: exporter.fetch_latest_ci_artifacts(forged_auto_dir, runner=forged_attempt_runner),
            AssertionError,
            "forged attempt rejected in auto mode",
        )
        assert not forged_auto_dir.exists()

        forged_explicit_dir = root / "dl_forged_explicit"
        _expect_raises(
            lambda: exporter.fetch_latest_ci_artifacts(forged_explicit_dir, run_id="300", runner=forged_attempt_runner),
            AssertionError,
            "forged attempt rejected in explicit mode",
        )
        assert not forged_explicit_dir.exists()

        # 4. Flag conflict & invalid run_id checks
        _expect_raises(
            lambda: exporter.run_export(
                output_root=root / "c1",
                project="fake-project",
                github_run_id="123",
                require_ci_provenance=False,
                client=good_client,
            ),
            ValueError,
            "github_run_id + allow_local conflict",
        )
        _expect_raises(
            lambda: exporter.run_export(
                output_root=root / "c2",
                dbt_target_dir=root / "some_dir",
                project="fake-project",
                github_run_id="123",
                client=good_client,
            ),
            ValueError,
            "dbt_target_dir + github_run_id conflict",
        )
        _expect_raises(
            lambda: exporter.run_export(
                output_root=root / "c3",
                dbt_target_dir=root / "some_dir",
                project="fake-project",
                fetch_latest_ci=True,
                client=good_client,
            ),
            ValueError,
            "dbt_target_dir + fetch_latest_ci conflict",
        )
        _expect_raises(
            lambda: exporter.run_export(
                output_root=root / "c4",
                project="fake-project",
                github_run_id="",
                client=good_client,
            ),
            ValueError,
            "empty github_run_id",
        )
        for bad_repo in ("not-a-repo-slug", ""):
            _expect_raises(
                lambda r=bad_repo: exporter.run_export(
                    output_root=root / f"bad_repo_{len(r)}",
                    project="fake-project",
                    github_repo=r,
                    github_run_id="123",
                    client=good_client,
                ),
                ValueError,
                f"invalid github_repo {bad_repo!r}",
            )

        # 5. Fork CI export with explicit --project & --github-repo
        fork_repo = "fork-owner/edtech-reconciliation-mart"
        fork_project = "fork-gcp-proj"
        fork_cmds: list[list[str]] = []

        def _fake_fork_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            fork_cmds.append(list(cmd))
            if cmd[:2] == ["gh", "api"]:
                assert cmd == ["gh", "api", f"repos/{fork_repo}/actions/runs/888999000"], cmd
                payload = {
                    "id": 888999000,
                    "status": "completed",
                    "conclusion": "success",
                    "event": "workflow_dispatch",
                    "head_branch": "main",
                    "head_sha": DEFAULT_SHA,
                    "created_at": "2026-12-03T05:00:00Z",
                    "path": ".github/workflows/dbt_ci.yml@refs/heads/main",
                    "run_attempt": 1,
                    "repository": {"full_name": fork_repo},
                    "head_repository": {"full_name": fork_repo},
                }
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
            if cmd[:3] == ["gh", "run", "download"]:
                assert "--repo" in cmd and cmd[cmd.index("--repo") + 1] == fork_repo, cmd
                dest = Path(cmd[cmd.index("--dir") + 1])
                _write_fake_dbt_artifacts(
                    dest,
                    project=fork_project,
                    ci_repository=fork_repo,
                    ci_run_id="888999000",
                    ci_sha=DEFAULT_SHA,
                    ci_event_name="workflow_dispatch",
                )
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            raise AssertionError(f"Unexpected gh command: {cmd}")

        fork_export = exporter.run_export(
            output_root=root / "exports_fork",
            project=fork_project,
            github_repo=fork_repo,
            github_run_id="888999000",
            client=good_client,
            gh_runner=_fake_fork_runner,
        )
        assert fork_export["project"] == fork_project
        assert fork_export["github_run_id"] == "888999000"
        assert fork_export["run_source"] == "github_actions"
        assert len(fork_cmds) == 2

    print("[PASS] Offline GitHub CI run selection, explicit run_id dispatch & eligibility checks")


def test_ci_helper_offline() -> None:
    """Verify CI BigQuery ownership guards and non-destructive Pages/CI artifact staging."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        keyfile = root / "fake-key.json"
        keyfile.write_text("{}", encoding="utf-8")
        profiles_dir = root / "profiles"
        env_file = root / "github_env"

        # 1. Conflict on create_dataset must NOT write ownership to github_env
        conflict_client = FakeCiBigQueryClient(conflict_on_create=True)
        _expect_raises(
            lambda: ci_helper.provision_ci_environment(
                client=conflict_client,  # type: ignore[arg-type]
                profiles_dir=profiles_dir,
                keyfile=keyfile,
                dataset_id="analytics_edtech_ci_fixture_deadbeef",
                github_env_path=env_file,
            ),
            Conflict,
            "dataset creation conflict",
        )
        assert not env_file.exists()

        # 2. Successful exclusive create writes profiles (0600) and ownership env
        ok_client = FakeCiBigQueryClient(conflict_on_create=False)
        created = ci_helper.provision_ci_environment(
            client=ok_client,  # type: ignore[arg-type]
            profiles_dir=profiles_dir,
            keyfile=keyfile,
            github_env_path=env_file,
        )
        assert created.startswith(ci_helper.DATASET_PREFIX)
        assert ok_client.created_datasets[0][1] is False
        assert ok_client.created_datasets[0][2] == 3600 * 1000
        env_text = env_file.read_text(encoding="utf-8")
        assert f"CI_FIXTURE_DATASET={created}" in env_text
        assert "CI_FIXTURE_DATASET_OWNED=true" in env_text

        # 3. Cleanup refuses unowned or non-prefixed datasets
        assert not ci_helper.cleanup_ci_dataset(ok_client, created, owned=False)  # type: ignore[arg-type]
        assert not ok_client.deleted_datasets
        _expect_raises(
            lambda: ci_helper.cleanup_ci_dataset(ok_client, "analytics_edtech", owned=True),  # type: ignore[arg-type]
            ValueError,
            "non-prefixed dataset cleanup guard",
        )
        assert ci_helper.cleanup_ci_dataset(ok_client, created, owned=True)  # type: ignore[arg-type]
        assert ok_client.deleted_datasets == [(f"johnserra.{created}", True, False)]

        # 4. Pages staging validation (non-destructive)
        docs_dir = root / "docs_target"
        docs_dir.mkdir()
        (docs_dir / "index.html").write_text("<html></html>", encoding="utf-8")
        (docs_dir / "manifest.json").write_text(json.dumps({"nodes": {}}), encoding="utf-8")
        (docs_dir / "catalog.json").write_text(json.dumps({"nodes": {}, "sources": {}}), encoding="utf-8")
        _expect_raises(
            lambda: ci_helper.stage_pages_site(docs_dir, root / "site_out_empty_cat"),
            AssertionError,
            "empty catalog rejection",
        )

        # Full catalog + secret scan
        full_catalog = {
            "nodes": {f"model.pkg.m{i}": {} for i in range(11)},
            "sources": {f"source.pkg.s{i}": {} for i in range(3)},
        }
        (docs_dir / "catalog.json").write_text(json.dumps(full_catalog), encoding="utf-8")
        (docs_dir / "manifest.json").write_text('{"private_key": "leaked"}', encoding="utf-8")
        _expect_raises(
            lambda: ci_helper.stage_pages_site(docs_dir, root / "site_out_secret"),
            AssertionError,
            "secret leak marker rejection",
        )

        (docs_dir / "manifest.json").write_text(json.dumps({"metadata": {"dbt_version": "1.12.8"}}), encoding="utf-8")
        (docs_dir / "partial_parse.msgpack").write_text("should-not-publish", encoding="utf-8")

        # Existing output_dir (e.g. docs/ or input dir) MUST fail without deleting contents!
        existing_docs = root / "existing_docs"
        existing_docs.mkdir()
        sentinel = existing_docs / "keep_me.json"
        sentinel.write_text("preserved", encoding="utf-8")
        _expect_raises(
            lambda: ci_helper.stage_pages_site(docs_dir, existing_docs),
            FileExistsError,
            "refuse overwriting existing output dir",
        )
        assert sentinel.read_text(encoding="utf-8") == "preserved"

        _expect_raises(
            lambda: ci_helper.stage_pages_site(docs_dir, docs_dir),
            FileExistsError,
            "refuse overwriting docs source dir",
        )
        assert (docs_dir / "index.html").is_file()

        dangling = root / "dangling_link"
        dangling.symlink_to(root / "nonexistent_target")
        _expect_raises(
            lambda: ci_helper.stage_pages_site(docs_dir, dangling),
            FileExistsError,
            "refuse overwriting symlink output dir",
        )

        site_out = root / "site_out"
        counts = ci_helper.stage_pages_site(docs_dir, site_out)
        assert counts == {"nodes": 11, "sources": 3}
        staged_names = sorted(p.name for p in site_out.iterdir())
        assert staged_names == [".nojekyll", "catalog.json", "index.html", "manifest.json"], staged_names

        # 5. stage_ci_test_artifacts validation
        ci_src = root / "dev_test_target"
        _write_fake_dbt_artifacts(ci_src, command="test", write_ci_metadata=False)

        existing_ci_out = root / "existing_ci_out"
        existing_ci_out.mkdir()
        (existing_ci_out / "keep.txt").write_text("ok", encoding="utf-8")
        _expect_raises(
            lambda: ci_helper.stage_ci_test_artifacts(
                test_target_dir=ci_src,
                output_dir=existing_ci_out,
                github_repository=exporter.DEFAULT_GITHUB_REPO,
                github_workflow="dbt CI & Docs",
                github_run_id="987654",
                github_run_attempt="1",
                github_sha=DEFAULT_SHA,
                github_ref="refs/heads/main",
                github_event_name="push",
            ),
            FileExistsError,
            "refuse overwriting existing ci artifact output dir",
        )
        assert (existing_ci_out / "keep.txt").read_text(encoding="utf-8") == "ok"

        _expect_raises(
            lambda: ci_helper.stage_ci_test_artifacts(
                test_target_dir=ci_src,
                output_dir=root / "bad_run_id_out",
                github_repository=exporter.DEFAULT_GITHUB_REPO,
                github_workflow="dbt CI & Docs",
                github_run_id="not-numeric",
                github_run_attempt="1",
                github_sha=DEFAULT_SHA,
                github_ref="refs/heads/main",
                github_event_name="push",
            ),
            ValueError,
            "invalid github_run_id",
        )

        ci_out = root / "ci_out"
        staged_meta = ci_helper.stage_ci_test_artifacts(
            test_target_dir=ci_src,
            output_dir=ci_out,
            github_repository=exporter.DEFAULT_GITHUB_REPO,
            github_workflow="dbt CI & Docs",
            github_run_id="987654",
            github_run_attempt="2",
            github_sha=DEFAULT_SHA,
            github_ref="refs/heads/main",
            github_event_name="push",
        )
        assert staged_meta["github_run_id"] == "987654"
        assert sorted(p.name for p in ci_out.iterdir()) == [
            "ci_run_metadata.json",
            "manifest.json",
            "run_results.json",
        ]

    print("[PASS] Offline CI helper & non-destructive Pages/artifact staging checks")


def test_tableau_workbook_calculations_offline() -> None:
    """Validate Tableau calculated field syntax, field bindings, and zero-denominator behavior."""
    spec_text = TABLEAU_SPEC_PATH.read_text(encoding="utf-8")
    formula_matches = re.findall(r"-\s+`(\[c_[A-Za-z0-9_]+\])`:\s+`([^`]+)`", spec_text)
    assert len(formula_matches) >= 14, f"Expected >= 14 calculated fields in spec, got {len(formula_matches)}"

    valid_columns: set[str] = set(exporter.DBT_SUMMARY_COLUMNS)
    for spec in exporter.MART_SPECS:
        valid_columns.update(col for col, _ in spec.columns)
    declared_params = set(re.findall(r"`(\[p_[A-Za-z0-9_]+\])`", spec_text))
    declared_calcs = {name.strip("[]") for name, _ in formula_matches}
    allowed_identifiers = valid_columns | {p.strip("[]") for p in declared_params} | declared_calcs

    forbidden_sql = re.compile(r"\b(?:NULLIF|COALESCE|SAFE_DIVIDE|COUNTIF|CAST)\b", re.IGNORECASE)
    for name, formula in formula_matches:
        assert not forbidden_sql.search(formula), f"Unsupported SQL function in Tableau formula {name}: {formula}"

        for open_ch, close_ch in (("(", ")"), ("{", "}"), ("[", "]")):
            assert formula.count(open_ch) == formula.count(close_ch), (
                f"Unbalanced {open_ch}{close_ch} in Tableau formula {name}: {formula}"
            )

        if formula.startswith("IF "):
            assert " THEN " in formula and formula.endswith(" END"), (
                f"Malformed Tableau IF...THEN...END syntax in {name}: {formula}"
            )
            assert " ELSE NULL " not in formula
        if formula.startswith("CASE "):
            assert " WHEN " in formula and " THEN " in formula and formula.endswith(" END"), (
                f"Malformed Tableau CASE...END syntax in {name}: {formula}"
            )

        for ident in re.findall(r"\[([A-Za-z0-9_]+)\]", formula):
            assert ident in allowed_identifiers, (
                f"Unknown Tableau identifier [{ident}] in {name}; not in exported CSV columns or spec symbols"
            )

    # Evaluate the four fixed conditional division formulas on non-zero and zero denominators
    conditional_div = {
        "[c_Lead_Conversion_Rate]": ("converted_lead_count", "lead_count"),
        "[c_Blended_CAC_USD]": ("total_acquisition_cost_usd", "newly_acquired_student_count"),
        "[c_Fanout_Overstatement_Pct]": ("c_Fanout_Overstatement_USD", "list_tuition_usd"),
        "[c_Test_Pass_Rate_Formatted]": ("passed_tests", "total_tests"),
    }
    formula_map = dict(formula_matches)
    for calc_name, (num_field, denom_field) in conditional_div.items():
        expr = formula_map[calc_name]
        match = re.fullmatch(
            r"IF\s+(?:SUM\(\[([A-Za-z0-9_]+)\]\)|\[([A-Za-z0-9_]+)\])\s*<>\s*0\s+THEN\s+"
            r"(?:SUM\(\[([A-Za-z0-9_]+)\]\)|\[([A-Za-z0-9_]+)\])\s*/\s*"
            r"(?:SUM\(\[([A-Za-z0-9_]+)\]\)|\[([A-Za-z0-9_]+)\])\s+END",
            expr,
        )
        assert match is not None, f"Expected Tableau conditional zero-guard syntax for {calc_name}, got: {expr}"
        guard_denom = match.group(1) or match.group(2)
        expr_num = match.group(3) or match.group(4)
        expr_denom = match.group(5) or match.group(6)
        assert guard_denom == denom_field == expr_denom and expr_num == num_field

        def _eval_calc(num: Decimal, denom: Decimal) -> Decimal | None:
            return (num / denom) if denom != 0 else None

        assert _eval_calc(Decimal("25"), Decimal("100")) == Decimal("0.25")
        assert _eval_calc(Decimal("25"), Decimal("0")) is None

    print(f"[PASS] Tableau workbook formula syntax & field checks ({len(formula_matches)} formulas validated)")


def _col_letters_to_index(letters: str) -> int:
    idx = 0
    for ch in letters:
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _read_xlsx_workbook(xlsx_path: Path) -> dict[str, tuple[list[str], list[list[Any]]]]:
    """Independently parse and validate an OOXML `.xlsx` archive using stdlib XML/Zip."""
    ns_main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    ns_rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    ns_pkg_rel = "http://schemas.openxmlformats.org/package/2006/relationships"

    parsed: dict[str, tuple[list[str], list[list[Any]]]] = {}
    with zipfile.ZipFile(xlsx_path, "r") as zf:
        names = set(zf.namelist())
        for required in (
            "[Content_Types].xml",
            "_rels/.rels",
            "xl/workbook.xml",
            "xl/_rels/workbook.xml.rels",
            "xl/styles.xml",
        ):
            assert required in names, f"Missing required OOXML archive part: {required}"

        ET.fromstring(zf.read("[Content_Types].xml"))
        ET.fromstring(zf.read("_rels/.rels"))
        styles_root = ET.fromstring(zf.read("xl/styles.xml"))
        cell_styles = styles_root.find(f"{{{ns_main}}}cellStyles")
        assert cell_styles is not None, "Missing <cellStyles> element in xl/styles.xml"
        normal_styles = [
            el
            for el in cell_styles.findall(f"{{{ns_main}}}cellStyle")
            if el.attrib.get("name") == "Normal"
            and el.attrib.get("xfId") == "0"
            and el.attrib.get("builtinId") == "0"
        ]
        assert normal_styles, "Missing default Normal builtinId='0' cellStyle in xl/styles.xml"

        wb_root = ET.fromstring(zf.read("xl/workbook.xml"))
        rels_root = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
        rel_targets = {
            el.attrib["Id"]: el.attrib["Target"]
            for el in rels_root.findall(f"{{{ns_pkg_rel}}}Relationship")
        }

        excel_epoch = date(1899, 12, 30)
        sheets_parent = wb_root.find(f"{{{ns_main}}}sheets")
        assert sheets_parent is not None
        for sheet_el in sheets_parent.findall(f"{{{ns_main}}}sheet"):
            sheet_name = sheet_el.attrib["name"]
            assert 1 <= len(sheet_name) <= 31, f"Invalid worksheet name length: {sheet_name!r}"
            rid = sheet_el.attrib[f"{{{ns_rel}}}id"]
            member_path = f"xl/{rel_targets[rid].lstrip('/')}"
            assert member_path in names, f"Missing worksheet XML: {member_path}"

            ws_root = ET.fromstring(zf.read(member_path))
            sheet_data = ws_root.find(f"{{{ns_main}}}sheetData")
            assert sheet_data is not None

            row_els = sheet_data.findall(f"{{{ns_main}}}row")
            assert row_els, f"Worksheet {sheet_name!r} has no rows"

            raw_rows: list[dict[int, Any]] = []
            max_col = -1
            for row_el in row_els:
                row_map: dict[int, Any] = {}
                for cell_el in row_el.findall(f"{{{ns_main}}}c"):
                    coord = cell_el.attrib["r"]
                    m_coord = re.fullmatch(r"([A-Z]+)([0-9]+)", coord)
                    assert m_coord is not None, f"Invalid cell coordinate: {coord!r}"
                    col_idx = _col_letters_to_index(m_coord.group(1))
                    max_col = max(max_col, col_idx)

                    cell_type = cell_el.attrib.get("t")
                    style = cell_el.attrib.get("s")
                    if cell_type == "inlineStr":
                        t_el = cell_el.find(f"{{{ns_main}}}is/{{{ns_main}}}t")
                        row_map[col_idx] = "" if t_el is None or t_el.text is None else t_el.text
                    elif cell_type == "b":
                        v_el = cell_el.find(f"{{{ns_main}}}v")
                        assert v_el is not None and v_el.text in {"0", "1"}
                        row_map[col_idx] = v_el.text == "1"
                    else:
                        v_el = cell_el.find(f"{{{ns_main}}}v")
                        assert v_el is not None and v_el.text is not None
                        if style == "1":
                            row_map[col_idx] = excel_epoch + timedelta(days=int(v_el.text))
                        elif style == "2":
                            serial = Decimal(v_el.text)
                            days_int = int(serial)
                            frac_seconds = ((serial - Decimal(days_int)) * Decimal(86400)).quantize(Decimal("0.000001"))
                            whole_secs = int(frac_seconds)
                            micros = int((frac_seconds - Decimal(whole_secs)) * Decimal(1_000_000))
                            base_dt = datetime.combine(excel_epoch + timedelta(days=days_int), datetime.min.time(), tzinfo=UTC)
                            row_map[col_idx] = base_dt + timedelta(seconds=whole_secs, microseconds=micros)
                        else:
                            row_map[col_idx] = Decimal(v_el.text)
                raw_rows.append(row_map)

            width = max_col + 1
            headers = [raw_rows[0].get(i) for i in range(width)]
            data_rows = [[r.get(i) for i in range(width)] for r in raw_rows[1:]]
            parsed[sheet_name] = (headers, data_rows)

    return parsed


def test_xlsx_packager_offline() -> None:
    """Verify OOXML .xlsx packaging fidelity, edge-case values, and atomic non-overwrite guards."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        target_dir = root / "target"
        _write_fake_dbt_artifacts(target_dir, generated_at="2026-12-03T05:00:00Z")
        exports_root = root / "exports"

        sample_rows = _sample_mart_rows()
        # Inject edge cases: leading-zero string, Unicode line separator U+2028,
        # embedded newline, padded whitespace + XML chars, null date/timestamp
        sample_rows["dim_students"][0]["first_converted_lead_id"] = "New\u2028York"
        sample_rows["dim_students"][0]["acquisition_channel"] = "00123 <&> 'padded' "
        sample_rows["dim_students"][0]["student_sk"] = "06e456"
        sample_rows["fct_enrollments"][0]["student_sk"] = "06e456"
        sample_rows["fct_enrollments"][0]["cohort_id"] = "Cohort A\nCohort B"
        sample_rows["fct_enrollments"][0]["first_billing_event_at_utc"] = None

        good_client = FakeExportBigQueryClient(
            snapshot_ts=datetime(2026, 12, 3, 5, 1, 0, tzinfo=UTC),
            table_modified=datetime(2026, 12, 3, 4, 59, 55, tzinfo=UTC),
            table_rows=sample_rows,
        )
        res = exporter.run_export(
            output_root=exports_root,
            dbt_target_dir=target_dir,
            project="fake-project",
            client=good_client,
        )
        latest_dir = (exports_root / "latest").resolve()
        xlsx_path = latest_dir / xlsx_exporter.XLSX_FILENAME
        assert xlsx_path.is_file()
        assert res["xlsx_workbook"]["sha256"] == _file_sha256(xlsx_path)

        # Standard Python csv.reader must see 1 data row on dim_students with New\u2028York intact
        with (latest_dir / "dim_students.csv").open("r", encoding="utf-8", newline="") as stu_csv_handle:
            stu_csv_rows = list(csv.DictReader(stu_csv_handle))
        assert len(stu_csv_rows) == 1
        assert stu_csv_rows[0]["first_converted_lead_id"] == "New\u2028York"

        sheets = _read_xlsx_workbook(xlsx_path)
        assert list(sheets.keys()) == [name for name, _, _ in exporter.ALL_TABLEAU_SHEET_SPECS]

        stu_headers, stu_rows = sheets["dim_students"]
        assert stu_headers == [col for col, _ in exporter.MART_SPECS[0].columns]
        assert len(stu_rows) == 1
        assert stu_rows[0][0] == "06e456"
        assert stu_rows[0][2] == "New\u2028York"
        assert stu_rows[0][3] == "00123 <&> 'padded' "

        enr_headers, enr_rows = sheets["fct_enrollments"]
        assert enr_headers == [col for col, _ in exporter.MART_SPECS[2].columns]
        idx_map = {col: i for i, col in enumerate(enr_headers)}
        assert len(enr_rows) == 1
        assert enr_rows[0][idx_map["cohort_id"]] == "Cohort A\nCohort B"
        assert enr_rows[0][idx_map["enrolled_month_local"]] == date(2025, 1, 1)
        assert enr_rows[0][idx_map["enrolled_date_utc"]] == date(2025, 1, 15)
        assert enr_rows[0][idx_map["enrolled_at_utc"]] == datetime(2025, 1, 15, 12, 0, 0, tzinfo=UTC)
        assert enr_rows[0][idx_map["is_current_active"]] is True
        assert enr_rows[0][idx_map["is_completed"]] is False
        assert enr_rows[0][idx_map["discount_usd"]] == Decimal("0")
        assert enr_rows[0][idx_map["first_billing_event_at_utc"]] is None

        sum_headers, sum_rows = sheets["dbt_run_summary"]
        assert sum_headers == list(exporter.DBT_SUMMARY_COLUMNS)
        assert sum_rows[0][0] == "github_actions"
        assert sum_rows[0][1] == "123456789"
        assert sum_rows[0][9] == date(2026, 12, 3)

        # Standalone packaging from verified export dir opens each CSV strictly once
        open_counts: dict[str, int] = {}
        orig_path_open = Path.open

        def _counting_open(self_path: Path, *args: Any, **kwargs: Any) -> Any:
            if self_path.parent == latest_dir and self_path.suffix == ".csv":
                open_counts[self_path.name] = open_counts.get(self_path.name, 0) + 1
            return orig_path_open(self_path, *args, **kwargs)

        standalone_out = root / "standalone.xlsx"
        Path.open = _counting_open  # type: ignore[method-assign]
        try:
            standalone_meta = xlsx_exporter.package_verified_export_dir(
                exports_root / "latest",
                standalone_out,
                exporter.ALL_TABLEAU_SHEET_SPECS,
            )
        finally:
            Path.open = orig_path_open  # type: ignore[method-assign]
        assert standalone_meta["total_rows"] == 7
        assert open_counts == {csv_name: 1 for _, csv_name, _ in exporter.ALL_TABLEAU_SHEET_SPECS}, open_counts
        standalone_sheets = _read_xlsx_workbook(standalone_out)
        assert len(standalone_sheets["dim_students"][1]) == 1
        assert standalone_sheets["dim_students"][1][0][2] == "New\u2028York"
        assert standalone_sheets["fct_enrollments"][1][0][idx_map["cohort_id"]] == "Cohort A\nCohort B"

        # Non-overwrite guard preserves existing file
        sentinel_out = root / "already_exists.xlsx"
        sentinel_out.write_bytes(b"KEEP_EXISTING_BYTES")
        _expect_raises(
            lambda: xlsx_exporter.package_verified_export_dir(
                exports_root / "latest",
                sentinel_out,
                exporter.ALL_TABLEAU_SHEET_SPECS,
            ),
            FileExistsError,
            "refuse overwriting existing xlsx output",
        )
        assert sentinel_out.read_bytes() == b"KEEP_EXISTING_BYTES"

        # Tampered same-header, same-row-count CSV detected in-stream before publishing output
        tampered_dir = root / "tampered_export"
        shutil.copytree(latest_dir, tampered_dir)
        courses_text = (tampered_dir / "dim_courses.csv").read_text(encoding="utf-8")
        assert ",C01," in courses_text
        (tampered_dir / "dim_courses.csv").write_text(courses_text.replace(",C01,", ",C99,"), encoding="utf-8")
        tampered_out = root / "tampered_out.xlsx"
        _expect_raises(
            lambda: xlsx_exporter.package_verified_export_dir(
                tampered_dir,
                tampered_out,
                exporter.ALL_TABLEAU_SHEET_SPECS,
            ),
            AssertionError,
            "same-row-count tampered CSV SHA mismatch before xlsx packaging",
        )
        assert not tampered_out.exists()

        # Post-os.link temp unlink failure warns cleanly without failing publication or masking errors
        orig_path_unlink = Path.unlink

        def _failing_tmp_unlink(self_path: Path, *args: Any, **kwargs: Any) -> None:
            if ".tmp_" in self_path.name:
                raise PermissionError("simulated post-link unlink error")
            orig_path_unlink(self_path, *args, **kwargs)

        postlink_warnings: list[str] = []
        postlink_out = root / "postlink_ok.xlsx"
        Path.unlink = _failing_tmp_unlink  # type: ignore[method-assign]
        try:
            postlink_meta = xlsx_exporter.package_verified_export_dir(
                exports_root / "latest",
                postlink_out,
                exporter.ALL_TABLEAU_SHEET_SPECS,
                cleanup_warnings_out=postlink_warnings,
            )
            assert postlink_out.is_file()
            assert postlink_meta["sha256"] == _file_sha256(postlink_out)
            assert len(postlink_warnings) == 1 and "simulated post-link unlink error" in postlink_warnings[0]

            err_warnings: list[str] = []
            _expect_raises(
                lambda: xlsx_exporter.package_verified_export_dir(
                    tampered_dir,
                    root / "tampered_with_unlink_err.xlsx",
                    exporter.ALL_TABLEAU_SHEET_SPECS,
                    cleanup_warnings_out=err_warnings,
                ),
                AssertionError,
                "temp unlink error must not mask original verification error",
            )
            assert len(err_warnings) == 1 and "simulated post-link unlink error" in err_warnings[0]
        finally:
            Path.unlink = orig_path_unlink  # type: ignore[method-assign]

        # Pre-1900-03-01 date explicitly rejected
        pre1900_dir = root / "pre1900_csv"
        pre1900_dir.mkdir()
        shutil.copytree(latest_dir, pre1900_dir, dirs_exist_ok=True)
        bad_csv = pre1900_dir / "bad_dates.csv"
        bad_csv.write_text("d\n1899-12-31\n", encoding="utf-8")
        _expect_raises(
            lambda: xlsx_exporter.write_xlsx_bundle(
                pre1900_dir,
                root / "pre1900.xlsx",
                [("bad_dates", "bad_dates.csv", (("d", "DATE"),))],
            ),
            ValueError,
            "pre-1900-03-01 date rejected",
        )

    print("[PASS] Offline OOXML .xlsx packager fidelity, single-open hashing, unlink isolation & non-overwrite checks")


def test_markdown_relative_links_offline() -> None:
    """Verify all relative links across repo markdown docs resolve cleanly and README steps are consistent."""
    doc_files = (
        REPO_ROOT / "README.md",
        REPO_ROOT / "POSTMORTEM.md",
        REPO_ROOT / "CHECKLIST.md",
        REPO_ROOT / "PROJECT_SPEC.md",
        REPO_ROOT / "tableau" / "TABLEAU_WORKBOOK_SPEC.md",
        REPO_ROOT / "docs" / "walkthrough_script.md",
    )
    checked_links = 0
    for doc_path in doc_files:
        text = doc_path.read_text(encoding="utf-8")
        for target in re.findall(r"\[[^\]]+\]\(([^)\s]+)\)", text):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            rel = target.split("#", 1)[0]
            resolved = (doc_path.parent / rel).resolve()
            assert resolved.exists(), f"Broken relative link in {doc_path.name}: {target!r} -> {resolved}"
            checked_links += 1

    readme_text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    for required_cmd in (
        "GCP_PROJECT_ID",
        "raw_edtech",
        ".venv/bin/dbt deps",
        "--allow-local-dbt-run",
        "gh workflow run dbt_ci.yml",
        '--repo "$GITHUB_REPO"',
        '--github-repo "$GITHUB_REPO"',
    ):
        assert required_cmd in readme_text, f"Missing {required_cmd!r} in README.md"
    assert "--limit 1 --json databaseId" not in readme_text

    env_override = {
        **os.environ,
        "GCP_PROJECT_ID": "custom-edtech-proj",
        "GITHUB_REPO": "fork-owner/edtech-reconciliation-mart",
    }
    proj_check = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import bq_utils, ci_bigquery_fixture_dataset, export_marts_for_tableau, verify_negative_validation_cases; "
                "assert bq_utils.DEFAULT_PROJECT == 'custom-edtech-proj'; "
                "assert ci_bigquery_fixture_dataset.DEFAULT_PROJECT == 'custom-edtech-proj'; "
                "assert verify_negative_validation_cases.DEFAULT_PROJECT == 'custom-edtech-proj'; "
                "assert export_marts_for_tableau.DEFAULT_PROJECT == 'custom-edtech-proj'; "
                "assert export_marts_for_tableau.DEFAULT_GITHUB_REPO == 'fork-owner/edtech-reconciliation-mart'"
            ),
        ],
        cwd=str(REPO_ROOT),
        env={**env_override, "PYTHONPATH": str(REPO_ROOT / "scripts")},
        capture_output=True,
        text=True,
        check=True,
    )
    assert proj_check.returncode == 0

    whitespace_env = {**os.environ, "GCP_PROJECT_ID": "   ", "GITHUB_REPO": "   "}
    ws_check = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import bq_utils, ci_bigquery_fixture_dataset, export_marts_for_tableau, verify_negative_validation_cases; "
                "assert bq_utils.DEFAULT_PROJECT == 'johnserra'; "
                "assert ci_bigquery_fixture_dataset.DEFAULT_PROJECT == 'johnserra'; "
                "assert verify_negative_validation_cases.DEFAULT_PROJECT == 'johnserra'; "
                "assert export_marts_for_tableau.DEFAULT_GITHUB_REPO == 'johnserra/edtech-reconciliation-mart'"
            ),
        ],
        cwd=str(REPO_ROOT),
        env={**whitespace_env, "PYTHONPATH": str(REPO_ROOT / "scripts")},
        capture_output=True,
        text=True,
        check=True,
    )
    assert ws_check.returncode == 0

    print(f"[PASS] Markdown relative links ({checked_links} links), shared GCP_PROJECT_ID & README checks")


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_live_tableau_export() -> None:
    """Verify local rejection by default, live local-opt-in export, and live CI-provenance export."""
    # 1. Default strict mode must reject raw local dbt_project/target (no ci_run_metadata.json)
    _expect_raises(
        lambda: exporter.run_export(require_ci_provenance=True),
        FileNotFoundError,
        "default export rejects un-provenanced local dbt_project/target",
    )

    # 2. Explicit local opt-in exports cleanly with blank CI fields (never fakes CI date)
    result = exporter.run_export(require_ci_provenance=False)
    latest_dir = exporter.DEFAULT_OUTPUT_ROOT / "latest"
    assert latest_dir.is_symlink(), f"Expected symlink at {latest_dir}"
    resolved_dir = latest_dir.resolve()
    assert resolved_dir == Path(result["export_dir"]).resolve()

    disk_manifest = json.loads((resolved_dir / "export_manifest.json").read_text(encoding="utf-8"))
    for filename, meta in disk_manifest["files"].items():
        csv_path = resolved_dir / filename
        assert csv_path.is_file(), f"Missing exported file {csv_path}"
        with csv_path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader)
            rows = list(reader)
        assert header == meta["columns"], f"Header mismatch on {filename}"
        assert len(rows) == meta["rows"], f"Row count mismatch on {filename}: {len(rows)} != {meta['rows']}"
        actual_sha = _file_sha256(csv_path)
        assert actual_sha == meta["sha256"], f"SHA mismatch on {filename}"

    injected = json.loads(INJECTED_MANIFEST_PATH.read_text(encoding="utf-8"))
    gen_meta = injected["generator_metadata"]
    defects = injected["defect_summary"]
    kpi_totals = injected["expected_kpi_totals"]

    with (resolved_dir / "fct_revenue_reconciliation.csv").open(encoding="utf-8") as handle:
        rec_rows = list(csv.DictReader(handle))
    with (resolved_dir / "fct_enrollments.csv").open(encoding="utf-8") as handle:
        enr_rows = list(csv.DictReader(handle))
    with (resolved_dir / "fct_lead_conversion.csv").open(encoding="utf-8") as handle:
        lead_rows = list(csv.DictReader(handle))
    with (resolved_dir / "dbt_run_summary.csv").open(encoding="utf-8") as handle:
        summary_rows = list(csv.DictReader(handle))

    assert len(enr_rows) == gen_meta["tables"]["raw_lms_enrollments"]["rows"] == kpi_totals["total_enrollments"]
    assert sum(1 for r in enr_rows if r["is_current_active"] == "true") == kpi_totals["current_active_enrollments"]
    assert sum(1 for r in enr_rows if r["is_completed"] == "true") == kpi_totals["completed_enrollments"]
    assert disk_manifest["files"]["dim_students.csv"]["rows"] == 40713
    assert disk_manifest["files"]["dim_courses.csv"]["rows"] == 10
    assert len(lead_rows) == 120
    assert len(rec_rows) == 127

    assert sum(int(r["lead_count"]) for r in lead_rows) == kpi_totals["total_leads"]
    assert sum(int(r["newly_acquired_student_count"]) for r in lead_rows) == kpi_totals["newly_acquired_students"]
    assert sum(Decimal(r["total_acquisition_cost_usd"]) for r in lead_rows) == Decimal(kpi_totals["total_acquisition_cost_usd"])

    assert sum(int(r["excess_delivery_count"]) for r in rec_rows) == defects["defect_1_duplicate_webhooks"]["excess_delivery_count"]
    assert sum(int(r["orphan_event_count"]) for r in rec_rows) == defects["defect_3_orphan_refunds"]["orphan_refund_event_count"]
    assert sum(Decimal(r["orphan_refund_usd"]) for r in rec_rows) == Decimal(defects["defect_3_orphan_refunds"]["orphan_refund_usd"])
    assert sum(Decimal(r["installment_fanout_overstatement_usd"]) for r in rec_rows) == Decimal(
        defects["defect_2_installment_fanout"]["list_tuition_overstatement_usd"]
    )
    assert sum(Decimal(r["net_cash_usd"]) for r in rec_rows) == Decimal(
        kpi_totals["total_net_cash_including_orphans_usd"]
    )

    xlsx_meta = disk_manifest["xlsx_workbook"]
    xlsx_path = resolved_dir / xlsx_meta["filename"]
    assert xlsx_path.is_file()
    assert _file_sha256(xlsx_path) == xlsx_meta["sha256"]
    assert xlsx_meta["sheets"] == {
        "dim_students": 40713,
        "dim_courses": 10,
        "fct_enrollments": 90000,
        "fct_lead_conversion": 120,
        "fct_revenue_reconciliation": 127,
        "dbt_run_summary": 1,
    }
    assert xlsx_meta["total_rows"] == 130971

    assert len(summary_rows) == 1
    assert summary_rows[0]["run_source"] == "local"
    assert summary_rows[0]["github_run_id"] == ""
    assert summary_rows[0]["last_ci_run_at_utc"] == ""
    assert summary_rows[0]["last_ci_run_date_utc"] == ""
    assert summary_rows[0]["dbt_run_generated_at_utc"].endswith("Z")
    assert summary_rows[0]["passed_tests"] == summary_rows[0]["total_tests"] == "142"
    assert summary_rows[0]["test_pass_rate"] == "1.000000"
    assert summary_rows[0]["models_built_count"] == ("11" if summary_rows[0]["dbt_command"] == "build" else "0")

    # 3. Verify stage-ci-artifacts -> strict CI-provenance export end-to-end against live BigQuery in temp dir
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        staged_ci_dir = tmp_path / "ci_artifacts"
        ci_helper.stage_ci_test_artifacts(
            test_target_dir=exporter.DEFAULT_DBT_TARGET_DIR,
            output_dir=staged_ci_dir,
            github_repository=exporter.DEFAULT_GITHUB_REPO,
            github_workflow="dbt CI & Docs",
            github_run_id="999888777",
            github_run_attempt="1",
            github_sha=DEFAULT_SHA,
            github_ref=exporter.DEFAULT_GITHUB_REF,
            github_event_name="push",
        )
        ci_exports_root = tmp_path / "ci_exports"
        ci_result = exporter.run_export(
            output_root=ci_exports_root,
            dbt_target_dir=staged_ci_dir,
            require_ci_provenance=True,
        )
        assert ci_result["run_source"] == "github_actions"
        assert ci_result["github_run_id"] == "999888777"
        with (ci_exports_root / "latest" / "dbt_run_summary.csv").open(encoding="utf-8") as handle:
            ci_summary_rows = list(csv.DictReader(handle))
        assert ci_summary_rows[0]["run_source"] == "github_actions"
        assert ci_summary_rows[0]["github_run_id"] == "999888777"
        assert ci_summary_rows[0]["last_ci_run_date_utc"] == "2026-12-03"

    print(
        f"[PASS] Live Tableau export verified at {resolved_dir.name}: "
        f"{len(enr_rows):,} enrollments, {len(rec_rows)} rec rows, "
        f"{summary_rows[0]['passed_tests']}/{summary_rows[0]['total_tests']} dbt tests passing "
        "(plus strict CI provenance rejection & stage-ci-artifacts live round-trip)"
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Verify CI workflows, helpers, Tableau specs, and CSV exports.")
    parser.add_argument("--offline-only", action="store_true", help="Run only offline unit/atomicity regressions.")
    args = parser.parse_args(argv)

    test_workflow_and_requirements_offline()
    test_dbt_artifact_validation_offline()
    test_exporter_atomicity_and_freshness_offline()
    test_github_ci_run_selection_offline()
    test_ci_helper_offline()
    test_tableau_workbook_calculations_offline()
    test_xlsx_packager_offline()
    test_markdown_relative_links_offline()

    if not args.offline_only:
        verify_live_tableau_export()


if __name__ == "__main__":
    main()
