"""Regression tests for transactional publication, staging TTL/cleanup, and snapshot immutability."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import tempfile
import uuid
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any

from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery

from bq_utils import (
    BILLING_SCHEMA,
    DEFAULT_LOCATION,
    DEFAULT_PROJECT,
    LEADS_SCHEMA,
    LMS_SCHEMA,
    build_client,
)
from load_raw_to_bigquery import (
    StagedTable,
    run_load,
)


def write_mini_dataset(
    base_dir: Path,
    lms_rows: list[str],
    billing_rows: list[str],
    lead_rows: list[str],
) -> tuple[Path, list[tuple[str, Path, list[bigquery.SchemaField]]]]:
    """Write minimal valid CSVs and a matching manifest into base_dir."""
    base_dir.mkdir(parents=True, exist_ok=True)
    specs_raw = [
        (
            "raw_lms_enrollments",
            base_dir / "raw_lms_enrollments.csv",
            LMS_SCHEMA,
            "enrollment_id,student_id,course_id,course_track,cohort_id,enrolled_at_local,timezone_name,list_tuition_usd,enrollment_status,lessons_completed,total_lessons,updated_at_utc",
            lms_rows,
        ),
        (
            "raw_billing_invoices",
            base_dir / "raw_billing_invoices.csv",
            BILLING_SCHEMA,
            "invoice_event_id,enrollment_id,student_id,event_type,installment_number,amount_usd,currency,event_timestamp_utc,webhook_received_at_utc",
            billing_rows,
        ),
        (
            "raw_crm_leads",
            base_dir / "raw_crm_leads.csv",
            LEADS_SCHEMA,
            "lead_id,student_id,acquisition_channel,acquisition_cost_usd,lead_created_at_utc,converted_at_utc",
            lead_rows,
        ),
    ]

    tables_meta: dict[str, dict[str, Any]] = {}
    table_specs: list[tuple[str, Path, list[bigquery.SchemaField]]] = []
    for name, path, schema, header, rows in specs_raw:
        payload = "\n".join([header, *rows]) + "\n"
        path.write_text(payload, encoding="utf-8")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        tables_meta[name] = {"rows": len(rows), "sha256": digest}
        table_specs.append((name, path, schema))

    manifest_path = base_dir / "manifest.json"
    manifest_path.write_text(
        json.dumps({"generator_metadata": {"tables": tables_meta}}, indent=2),
        encoding="utf-8",
    )
    return manifest_path, table_specs


def fetch_ids(client: bigquery.Client, dataset: str, table_name: str, id_col: str) -> list[str]:
    """Read sorted ID column values from a BigQuery table."""
    q = f"SELECT `{id_col}` AS id FROM `{DEFAULT_PROJECT}.{dataset}.{table_name}` ORDER BY 1"
    return [row.id for row in client.query(q).result()]


def test_transactional_rollback_and_snapshot_immutability(
    client: bigquery.Client,
    dataset_id: str,
) -> None:
    """Verify live BigQuery rollback on 2nd-table failure and snapshot TOCTOU immunity."""
    with tempfile.TemporaryDirectory(prefix="edtech_tx_files_") as tmp:
        tmp_path = Path(tmp)

        # Generation 1 baseline
        g1_manifest, g1_specs = write_mini_dataset(
            tmp_path / "gen1",
            lms_rows=[
                "ENR_G1,STU_1,C01,Data Analytics,2025-Q1-A,2025-01-15 10:00:00,Europe/Istanbul,1000.00,active,1,10,2025-01-16T00:00:00Z"
            ],
            billing_rows=[
                "INV_G1,ENR_G1,STU_1,invoice,1,1000.00,USD,2025-01-15T07:05:00Z,2025-01-15T07:06:00Z"
            ],
            lead_rows=[
                "LEAD_G1,STU_1,Referral,15.00,2025-01-10T00:00:00Z,2025-01-14T00:00:00Z"
            ],
        )
        run_load(client, dataset=dataset_id, manifest_path=g1_manifest, table_specs=g1_specs)
        assert fetch_ids(client, dataset_id, "raw_lms_enrollments", "enrollment_id") == ["ENR_G1"]
        assert fetch_ids(client, dataset_id, "raw_billing_invoices", "invoice_event_id") == ["INV_G1"]
        assert fetch_ids(client, dataset_id, "raw_crm_leads", "lead_id") == ["LEAD_G1"]
        print("[PASS] generation_1_baseline_published")

        # Generation 2 with failure injected on 2nd staged table inside the transaction
        g2_manifest, g2_specs = write_mini_dataset(
            tmp_path / "gen2",
            lms_rows=[
                "ENR_G2_1,STU_1,C01,Data Analytics,2025-Q1-A,2025-01-15 10:00:00,Europe/Istanbul,1000.00,active,1,10,2025-01-16T00:00:00Z",
                "ENR_G2_2,STU_2,C01,Data Analytics,2025-Q1-A,2025-01-16 10:00:00,Europe/Istanbul,1000.00,active,1,10,2025-01-16T00:00:00Z",
            ],
            billing_rows=[
                "INV_G2_1,ENR_G2_1,STU_1,invoice,1,1000.00,USD,2025-01-15T07:05:00Z,2025-01-15T07:06:00Z",
                "INV_G2_2,ENR_G2_2,STU_2,invoice,1,1000.00,USD,2025-01-16T07:05:00Z,2025-01-16T07:06:00Z",
            ],
            lead_rows=[
                "LEAD_G2_1,STU_1,Referral,15.00,2025-01-10T00:00:00Z,2025-01-14T00:00:00Z",
                "LEAD_G2_2,STU_2,LinkedIn,25.00,2025-01-11T00:00:00Z,2025-01-15T00:00:00Z",
            ],
        )

        hook_completed = False

        def fail_second_table_in_tx(bq_client: bigquery.Client, staged: list[StagedTable]) -> None:
            nonlocal hook_completed
            billing_staged = next(s for s in staged if s.table_name == "raw_billing_invoices")
            bq_client.query(
                f"DELETE FROM `{billing_staged.staged_ref}` WHERE invoice_event_id = 'INV_G2_2'"
            ).result()
            hook_completed = True

        caught_exc: GoogleAPICallError | None = None
        try:
            run_load(
                client,
                dataset=dataset_id,
                manifest_path=g2_manifest,
                table_specs=g2_specs,
                before_publish_hook=fail_second_table_in_tx,
            )
        except GoogleAPICallError as exc:
            caught_exc = exc

        if not hook_completed:
            raise AssertionError("Mutation hook did not complete before transaction failure check")
        expected_msg = f"Published row count mismatch on {DEFAULT_PROJECT}.{dataset_id}.raw_billing_invoices"
        if caught_exc is None or expected_msg not in str(caught_exc):
            raise AssertionError(
                f"Expected BigQuery ASSERT failure '{expected_msg}', got {caught_exc!r}"
            )

        # Verify zero leftover staging tables and ALL THREE live tables still hold Generation 1!
        remaining_tables = sorted(t.table_id for t in client.list_tables(f"{DEFAULT_PROJECT}.{dataset_id}"))
        if remaining_tables != ["raw_billing_invoices", "raw_crm_leads", "raw_lms_enrollments"]:
            raise AssertionError(f"Unexpected leftover tables after rollback: {remaining_tables}")

        assert fetch_ids(client, dataset_id, "raw_lms_enrollments", "enrollment_id") == ["ENR_G1"]
        assert fetch_ids(client, dataset_id, "raw_billing_invoices", "invoice_event_id") == ["INV_G1"]
        assert fetch_ids(client, dataset_id, "raw_crm_leads", "lead_id") == ["LEAD_G1"]
        print("[PASS] transactional_rollback_on_second_table_failure")

        # Check 2: Overwrite source CSVs on disk AFTER snapshot+SHA verification, BEFORE upload.
        lms_path = dict((name, p) for name, p, _ in g2_specs)["raw_lms_enrollments"]

        def tamper_source_after_snapshot() -> None:
            tampered_rows = [
                "ENR_TAMPER_1,STU_1,C01,Data Analytics,2025-Q1-A,2025-01-15 10:00:00,Europe/Istanbul,1000.00,active,1,10,2025-01-16T00:00:00Z",
                "ENR_TAMPER_2,STU_2,C01,Data Analytics,2025-Q1-A,2025-01-16 10:00:00,Europe/Istanbul,1000.00,active,1,10,2025-01-16T00:00:00Z",
            ]
            header = lms_path.read_text(encoding="utf-8").splitlines()[0]
            lms_path.write_text("\n".join([header, *tampered_rows]) + "\n", encoding="utf-8")

        run_load(
            client,
            dataset=dataset_id,
            manifest_path=g2_manifest,
            table_specs=g2_specs,
            before_stage_hook=tamper_source_after_snapshot,
        )
        assert fetch_ids(client, dataset_id, "raw_lms_enrollments", "enrollment_id") == ["ENR_G2_1", "ENR_G2_2"]
        assert fetch_ids(client, dataset_id, "raw_billing_invoices", "invoice_event_id") == ["INV_G2_1", "INV_G2_2"]
        assert fetch_ids(client, dataset_id, "raw_crm_leads", "lead_id") == ["LEAD_G2_1", "LEAD_G2_2"]
        print("[PASS] snapshot_immutability_against_midrun_file_replacement")


def test_staging_ttl_and_ownership_on_upload_error() -> None:
    """Verify run_load() pre-sets TTL, registers ownership before upload, and cleans up on error."""
    created_calls: list[tuple[str, Any, bool]] = []
    deleted_refs: list[str] = []
    load_attempts = 0

    class FakeJob:
        def result(self) -> None:
            return None

    class FakeTableInfo:
        num_rows = 1

    class FakeClient:
        def create_table(self, table: bigquery.Table, exists_ok: bool = False) -> bigquery.Table:
            created_calls.append((str(table.reference), table.expires, exists_ok))
            return table

        def load_table_from_file(self, *args: Any, **kwargs: Any) -> Any:
            nonlocal load_attempts
            load_attempts += 1
            if load_attempts == 2:
                raise RuntimeError("simulated upload error")
            return FakeJob()

        def get_table(self, ref: str) -> FakeTableInfo:
            return FakeTableInfo()

        def delete_table(self, ref: str, not_found_ok: bool = False) -> None:
            deleted_refs.append(ref)

    with tempfile.TemporaryDirectory(prefix="edtech_fake_run_load_") as tmp:
        manifest_path, specs = write_mini_dataset(
            Path(tmp),
            lms_rows=[
                "ENR_1,STU_1,C01,Data Analytics,2025-Q1-A,2025-01-15 10:00:00,Europe/Istanbul,1000.00,active,1,10,2025-01-16T00:00:00Z"
            ],
            billing_rows=[
                "INV_1,ENR_1,STU_1,invoice,1,1000.00,USD,2025-01-15T07:05:00Z,2025-01-15T07:06:00Z"
            ],
            lead_rows=[
                "LEAD_1,STU_1,Referral,15.00,2025-01-10T00:00:00Z,2025-01-14T00:00:00Z"
            ],
        )
        fake_client = FakeClient()
        caught_error: RuntimeError | None = None
        try:
            run_load(
                fake_client,  # type: ignore[arg-type]
                dataset="raw_edtech",
                manifest_path=manifest_path,
                table_specs=specs,
            )
        except RuntimeError as exc:
            caught_error = exc

        if caught_error is None or str(caught_error) != "simulated upload error":
            raise AssertionError(f"Expected simulated upload error, got {caught_error!r}")

        assert len(created_calls) == 2
        for _, expires, exists_ok in created_calls:
            assert exists_ok is False
            assert expires is not None
        assert deleted_refs == [call[0] for call in created_calls]
    print("[PASS] staging_table_ttl_and_ownership_on_upload_error")


def test_cleanup_errors_preserve_outcomes_and_continue() -> None:
    """Verify per-table cleanup failures do not mask results/errors or skip remaining tables."""

    class FakeJob:
        def result(self) -> None:
            return None

    class FakeTableInfo:
        num_rows = 1

    class CleanupFailFakeClient:
        def __init__(self, fail_upload_on_call: int | None) -> None:
            self.fail_upload_on_call = fail_upload_on_call
            self.upload_calls = 0
            self.staged_creates: list[str] = []
            self.attempted_deletes: list[str] = []

        def create_table(self, table: bigquery.Table, exists_ok: bool = False) -> bigquery.Table:
            if not exists_ok:
                self.staged_creates.append(str(table.reference))
            return table

        def load_table_from_file(self, *args: Any, **kwargs: Any) -> Any:
            self.upload_calls += 1
            if self.fail_upload_on_call is not None and self.upload_calls == self.fail_upload_on_call:
                raise RuntimeError("simulated upload error")
            return FakeJob()

        def get_table(self, ref: str) -> FakeTableInfo:
            return FakeTableInfo()

        def query(self, sql: str) -> FakeJob:
            return FakeJob()

        def delete_table(self, ref: str, not_found_ok: bool = False) -> None:
            self.attempted_deletes.append(ref)
            if len(self.attempted_deletes) == 1:
                raise RuntimeError("cleanup failed")

    with tempfile.TemporaryDirectory(prefix="edtech_fake_cleanup_") as tmp:
        manifest_path, specs = write_mini_dataset(
            Path(tmp),
            lms_rows=[
                "ENR_1,STU_1,C01,Data Analytics,2025-Q1-A,2025-01-15 10:00:00,Europe/Istanbul,1000.00,active,1,10,2025-01-16T00:00:00Z"
            ],
            billing_rows=[
                "INV_1,ENR_1,STU_1,invoice,1,1000.00,USD,2025-01-15T07:05:00Z,2025-01-15T07:06:00Z"
            ],
            lead_rows=[
                "LEAD_1,STU_1,Referral,15.00,2025-01-10T00:00:00Z,2025-01-14T00:00:00Z"
            ],
        )

        # 1. Post-commit cleanup failure preserves returned publication counts and cleans all 3 tables.
        client_ok = CleanupFailFakeClient(fail_upload_on_call=None)
        warnings_ok: list[tuple[str, str]] = []
        stderr_ok = io.StringIO()
        with redirect_stderr(stderr_ok):
            published = run_load(
                client_ok,  # type: ignore[arg-type]
                dataset="raw_edtech",
                manifest_path=manifest_path,
                table_specs=specs,
                cleanup_warnings_out=warnings_ok,
            )
        assert published == {
            "raw_lms_enrollments": 1,
            "raw_billing_invoices": 1,
            "raw_crm_leads": 1,
        }
        assert len(client_ok.staged_creates) == 3
        assert client_ok.attempted_deletes == client_ok.staged_creates
        assert warnings_ok == [(client_ok.staged_creates[0], "cleanup failed")]
        assert "cleanup failed" in stderr_ok.getvalue()

        # 2. Post-error cleanup failure preserves the original upload exception and cleans both tables.
        client_err = CleanupFailFakeClient(fail_upload_on_call=2)
        warnings_err: list[tuple[str, str]] = []
        stderr_err = io.StringIO()
        caught_exc: RuntimeError | None = None
        with redirect_stderr(stderr_err):
            try:
                run_load(
                    client_err,  # type: ignore[arg-type]
                    dataset="raw_edtech",
                    manifest_path=manifest_path,
                    table_specs=specs,
                    cleanup_warnings_out=warnings_err,
                )
            except RuntimeError as exc:
                caught_exc = exc

        if caught_exc is None or str(caught_exc) != "simulated upload error":
            raise AssertionError(f"Expected original simulated upload error, got {caught_exc!r}")
        assert len(client_err.staged_creates) == 2
        assert client_err.attempted_deletes == client_err.staged_creates
        assert warnings_err == [(client_err.staged_creates[0], "cleanup failed")]
        assert "cleanup failed" in stderr_err.getvalue()
    print("[PASS] cleanup_errors_preserve_outcomes_and_continue")


def main() -> int:
    test_staging_ttl_and_ownership_on_upload_error()
    test_cleanup_errors_preserve_outcomes_and_continue()

    client = build_client()
    dataset_id = f"raw_edtech_txtest_{uuid.uuid4().hex}"
    full_dataset_id = f"{DEFAULT_PROJECT}.{dataset_id}"
    dataset = bigquery.Dataset(full_dataset_id)
    dataset.location = DEFAULT_LOCATION
    dataset.default_table_expiration_ms = 3600 * 1000
    owns_dataset = False

    try:
        client.create_dataset(dataset, exists_ok=False)
        owns_dataset = True
        test_transactional_rollback_and_snapshot_immutability(client, dataset_id)
    finally:
        if owns_dataset:
            client.delete_dataset(full_dataset_id, delete_contents=True, not_found_ok=True)

    print("All 4 raw loader atomicity and snapshot immutability checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
