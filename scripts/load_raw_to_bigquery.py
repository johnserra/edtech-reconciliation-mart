"""Load generated raw EdTech CSV extracts into BigQuery `raw_edtech` atomically.

1. Copies and SHA-256-verifies all three CSVs into an immutable (`0400`)
   per-run temporary snapshot directory before any BigQuery call.
2. Exclusively creates UUID-suffixed staging tables (`exists_ok=False`) with
   a 1-hour TTL pre-configured and registers cleanup ownership immediately
   upon creation, before loading from the immutable snapshot files.
3. Publishes all three table replacements inside a single BigQuery multi-statement
   transaction (`BEGIN TRANSACTION ... COMMIT TRANSACTION`) with per-table row
   `ASSERT` checks and explicit `ROLLBACK TRANSACTION` on error.
"""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from bq_utils import (
    BILLING_SCHEMA,
    DEFAULT_PROJECT,
    LEADS_SCHEMA,
    LMS_SCHEMA,
    RAW_DATASET,
    build_client,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "data" / "raw"
MANIFEST_PATH = REPO_ROOT / "docs" / "injected_defects_manifest.json"

DEFAULT_TABLE_SPECS: list[tuple[str, Path, list[bigquery.SchemaField]]] = [
    ("raw_lms_enrollments", RAW_DIR / "raw_lms_enrollments.csv", LMS_SCHEMA),
    ("raw_billing_invoices", RAW_DIR / "raw_billing_invoices.csv", BILLING_SCHEMA),
    ("raw_crm_leads", RAW_DIR / "raw_crm_leads.csv", LEADS_SCHEMA),
]


@dataclass(frozen=True)
class ValidatedSnapshot:
    """Immutable local CSV snapshot verified against manifest row count and SHA-256."""

    table_name: str
    snapshot_path: Path
    schema: list[bigquery.SchemaField]
    expected_rows: int


@dataclass(frozen=True)
class StagedTable:
    """BigQuery staging table created and verified for transactional publication."""

    table_name: str
    staged_ref: str
    schema: list[bigquery.SchemaField]
    expected_rows: int


def snapshot_and_validate_inputs(
    snapshot_dir: Path,
    expected_tables: dict[str, dict[str, Any]],
    table_specs: list[tuple[str, Path, list[bigquery.SchemaField]]] = DEFAULT_TABLE_SPECS,
) -> list[ValidatedSnapshot]:
    """Copy each CSV into an immutable per-run snapshot while verifying count and SHA-256."""
    for _, csv_path, _ in table_specs:
        if not csv_path.exists():
            raise FileNotFoundError(f"Raw CSV not found before load: {csv_path}")

    snapshots: list[ValidatedSnapshot] = []
    for table_name, csv_path, schema in table_specs:
        if table_name not in expected_tables:
            raise AssertionError(f"Table {table_name} missing from manifest generator_metadata.tables")

        expected_rows = int(expected_tables[table_name]["rows"])
        expected_sha = str(expected_tables[table_name]["sha256"])

        snapshot_path = snapshot_dir / f"{table_name}.csv"
        digest = hashlib.sha256()
        line_count = 0
        with csv_path.open("rb") as src, snapshot_path.open("wb") as dst:
            for raw_line in src:
                dst.write(raw_line)
                digest.update(raw_line)
                line_count += 1

        snapshot_path.chmod(0o400)

        if line_count < 1:
            raise AssertionError(f"CSV file is empty (missing header): {csv_path}")
        actual_rows = line_count - 1
        actual_sha = digest.hexdigest()

        if actual_sha != expected_sha:
            raise AssertionError(
                f"SHA-256 mismatch for {csv_path.name}: actual={actual_sha}, manifest={expected_sha}"
            )
        if actual_rows != expected_rows:
            raise AssertionError(
                f"CSV row count mismatch for {csv_path.name}: actual={actual_rows}, manifest={expected_rows}"
            )

        snapshots.append(
            ValidatedSnapshot(
                table_name=table_name,
                snapshot_path=snapshot_path,
                schema=schema,
                expected_rows=expected_rows,
            )
        )
    return snapshots


def stage_snapshots(
    client: bigquery.Client,
    snapshots: list[ValidatedSnapshot],
    dataset: str,
    owned_staging_tables: list[str],
) -> list[StagedTable]:
    """Exclusively create TTL-configured staging tables, record ownership, and upload snapshots."""
    load_id = uuid.uuid4().hex
    staged_tables: list[StagedTable] = []

    for snap in snapshots:
        staged_ref = f"{DEFAULT_PROJECT}.{dataset}.{snap.table_name}__load_{load_id}"
        staged_table = bigquery.Table(staged_ref, schema=snap.schema)
        staged_table.expires = datetime.now(UTC) + timedelta(hours=1)
        client.create_table(staged_table, exists_ok=False)
        owned_staging_tables.append(staged_ref)

        job_config = bigquery.LoadJobConfig(
            schema=snap.schema,
            skip_leading_rows=1,
            source_format=bigquery.SourceFormat.CSV,
            write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
            allow_quoted_newlines=False,
        )
        with snap.snapshot_path.open("rb") as handle:
            job = client.load_table_from_file(handle, staged_ref, job_config=job_config)
        job.result()

        actual_rows = int(client.get_table(staged_ref).num_rows)
        if actual_rows != snap.expected_rows:
            raise AssertionError(
                f"Staged row count mismatch for {staged_ref}: loaded={actual_rows}, expected={snap.expected_rows}"
            )
        staged_tables.append(
            StagedTable(
                table_name=snap.table_name,
                staged_ref=staged_ref,
                schema=snap.schema,
                expected_rows=snap.expected_rows,
            )
        )
    return staged_tables


def build_publish_transaction_sql(staged_tables: list[StagedTable], dataset: str) -> str:
    """Build a single multi-statement BigQuery transaction replacing all live tables."""
    statements: list[str] = ["BEGIN", "  BEGIN TRANSACTION;"]
    for st in staged_tables:
        live_ref = f"{DEFAULT_PROJECT}.{dataset}.{st.table_name}"
        cols = ", ".join(f"`{field.name}`" for field in st.schema)
        statements.extend(
            [
                f"    DELETE FROM `{live_ref}` WHERE TRUE;",
                f"    INSERT INTO `{live_ref}` ({cols}) SELECT {cols} FROM `{st.staged_ref}`;",
                (
                    f"    ASSERT (SELECT COUNT(*) FROM `{live_ref}`) = {st.expected_rows} "
                    f"AS 'Published row count mismatch on {live_ref}';"
                ),
            ]
        )
    statements.extend(
        [
            "  COMMIT TRANSACTION;",
            "EXCEPTION WHEN ERROR THEN",
            "  ROLLBACK TRANSACTION;",
            "  RAISE;",
            "END;",
        ]
    )
    return "\n".join(statements)


def publish_staged_tables(
    client: bigquery.Client,
    staged_tables: list[StagedTable],
    dataset: str,
) -> dict[str, int]:
    """Bootstrap missing live tables outside the transaction, then swap all rows atomically."""
    for st in staged_tables:
        live_ref = f"{DEFAULT_PROJECT}.{dataset}.{st.table_name}"
        client.create_table(bigquery.Table(live_ref, schema=st.schema), exists_ok=True)

    tx_sql = build_publish_transaction_sql(staged_tables, dataset)
    client.query(tx_sql).result()
    return {st.table_name: st.expected_rows for st in staged_tables}


def cleanup_staging_tables(
    client: bigquery.Client,
    owned_staging_tables: list[str],
    cleanup_warnings_out: list[tuple[str, str]] | None = None,
) -> None:
    """Attempt deletion of every owned staging table, isolating per-table errors."""
    for staged_ref in owned_staging_tables:
        try:
            client.delete_table(staged_ref, not_found_ok=True)
        except Exception as exc:
            print(
                f"WARN: failed to delete staging table {staged_ref} (1h TTL active): {exc}",
                file=sys.stderr,
            )
            if cleanup_warnings_out is not None:
                cleanup_warnings_out.append((staged_ref, str(exc)))


def run_load(
    client: bigquery.Client,
    dataset: str = RAW_DATASET,
    manifest_path: Path = MANIFEST_PATH,
    table_specs: list[tuple[str, Path, list[bigquery.SchemaField]]] = DEFAULT_TABLE_SPECS,
    before_stage_hook: Callable[[], None] | None = None,
    before_publish_hook: Callable[[bigquery.Client, list[StagedTable]], None] | None = None,
    cleanup_warnings_out: list[tuple[str, str]] | None = None,
) -> dict[str, int]:
    """Snapshot, validate, stage, and transactionally publish all raw tables."""
    if not manifest_path.exists():
        raise FileNotFoundError(f"Manifest not found at {manifest_path}. Run generate_edtech_data.py first.")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected_tables = manifest["generator_metadata"]["tables"]

    owned_staging_tables: list[str] = []
    with tempfile.TemporaryDirectory(prefix="edtech_raw_snapshot_") as tmp_dir:
        snapshots = snapshot_and_validate_inputs(Path(tmp_dir), expected_tables, table_specs)
        if before_stage_hook is not None:
            before_stage_hook()

        try:
            staged_tables = stage_snapshots(client, snapshots, dataset, owned_staging_tables)
            if before_publish_hook is not None:
                before_publish_hook(client, staged_tables)
            return publish_staged_tables(client, staged_tables, dataset)
        finally:
            cleanup_staging_tables(client, owned_staging_tables, cleanup_warnings_out)


def main() -> int:
    client = build_client()
    published = run_load(client)
    for table_name, rows in published.items():
        print(
            f"Published {DEFAULT_PROJECT}.{RAW_DATASET}.{table_name}: "
            f"{rows:,} rows (snapshot sha256 + single-tx verified)"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
