"""Manage isolated BigQuery fixture datasets and Pages artifacts for dbt CI.

Provides ownership-guarded BigQuery fixture dataset provisioning/cleanup,
credential-free syntax profile generation for fork PR `dbt parse` checks, and
verification/staging of `dbt docs` GitHub Pages output.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

from google.cloud import bigquery
from google.oauth2 import service_account

DEFAULT_PROJECT = (os.environ.get("GCP_PROJECT_ID") or "").strip() or "johnserra"
DEFAULT_LOCATION = "US"
ANALYTICS_DATASET = "analytics_edtech"
DATASET_PREFIX = "analytics_edtech_ci_fixture_"
_DATASET_ID_RE = re.compile(r"^analytics_edtech_ci_fixture_[a-z0-9_]+$")
_FORBIDDEN_DOC_MARKERS = ("BEGIN PRIVATE KEY", '"private_key"', "client_secret")
_PAGES_REQUIRED_FILES = ("index.html", "manifest.json", "catalog.json")
_CI_ARTIFACT_REQUIRED_FILES = ("manifest.json", "run_results.json")
_GITHUB_DIGITS_RE = re.compile(r"^[1-9][0-9]*$")
_GITHUB_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_GITHUB_REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def _build_client(keyfile: Path, project: str = DEFAULT_PROJECT) -> bigquery.Client:
    """Create an authenticated BigQuery client from an explicit keyfile path."""
    if not keyfile.exists():
        raise FileNotFoundError(f"Service account key not found at {keyfile}")
    credentials = service_account.Credentials.from_service_account_file(str(keyfile))
    return bigquery.Client(project=project, credentials=credentials, location=DEFAULT_LOCATION)


def _write_profiles_file(
    profiles_dir: Path,
    dev_block: dict[str, str | int],
    fixture_block: dict[str, str | int],
) -> Path:
    """Write a restrictive-permission `profiles.yml` for dev and fixture targets."""
    profiles_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(profiles_dir, 0o700)
    profiles_path = profiles_dir / "profiles.yml"

    def _format_target(name: str, cfg: dict[str, str | int]) -> list[str]:
        lines = [f"    {name}:"]
        for key, value in cfg.items():
            if isinstance(value, int):
                lines.append(f"      {key}: {value}")
            else:
                escaped = str(value).replace("'", "''")
                lines.append(f"      {key}: '{escaped}'")
        return lines

    lines = [
        "edtech_reconciliation_mart:",
        "  target: dev",
        "  outputs:",
        *_format_target("dev", dev_block),
        *_format_target("fixture", fixture_block),
        "",
    ]
    profiles_path.write_text("\n".join(lines), encoding="utf-8")
    os.chmod(profiles_path, 0o600)
    return profiles_path


def write_syntax_profiles(
    profiles_dir: Path,
    project: str = DEFAULT_PROJECT,
    location: str = DEFAULT_LOCATION,
) -> Path:
    """Write credential-free dummy oauth profiles for `dbt deps` and `dbt parse`."""
    base = {
        "type": "bigquery",
        "method": "oauth",
        "project": project,
        "location": location,
        "threads": 4,
    }
    dev_cfg = {**base, "dataset": ANALYTICS_DATASET}
    fixture_cfg = {**base, "dataset": f"{DATASET_PREFIX}syntax"}
    return _write_profiles_file(profiles_dir, dev_cfg, fixture_cfg)


def _validate_ci_dataset_id(dataset_id: str) -> None:
    """Enforce strict prefix naming so production datasets can never be targeted."""
    if not _DATASET_ID_RE.fullmatch(dataset_id):
        raise ValueError(
            f"Invalid CI fixture dataset ID {dataset_id!r}; expected pattern {_DATASET_ID_RE.pattern}"
        )


def provision_ci_environment(
    client: bigquery.Client,
    profiles_dir: Path,
    keyfile: Path,
    dataset_id: str | None = None,
    github_env_path: Path | None = None,
    ttl_seconds: int = 3600,
) -> str:
    """Create an exclusive per-run BigQuery fixture dataset and write matching profiles.yml.

    Ownership is recorded to `github_env_path` only after `create_dataset(..., exists_ok=False)`
    succeeds exclusively.
    """
    resolved_id = dataset_id or f"{DATASET_PREFIX}{uuid.uuid4().hex[:12]}"
    _validate_ci_dataset_id(resolved_id)

    target_common: dict[str, str | int] = {
        "type": "bigquery",
        "method": "service-account",
        "project": client.project,
        "location": DEFAULT_LOCATION,
        "keyfile": str(keyfile),
        "threads": 4,
        "job_execution_timeout_seconds": 300,
        "priority": "interactive",
    }
    _write_profiles_file(
        profiles_dir,
        {**target_common, "dataset": ANALYTICS_DATASET},
        {**target_common, "dataset": resolved_id},
    )

    dataset = bigquery.Dataset(f"{client.project}.{resolved_id}")
    dataset.location = DEFAULT_LOCATION
    dataset.default_table_expiration_ms = ttl_seconds * 1000
    client.create_dataset(dataset, exists_ok=False)

    if github_env_path is not None:
        try:
            with github_env_path.open("a", encoding="utf-8") as handle:
                handle.write(f"CI_FIXTURE_DATASET={resolved_id}\n")
                handle.write("CI_FIXTURE_DATASET_OWNED=true\n")
        except Exception:
            try:
                client.delete_dataset(
                    f"{client.project}.{resolved_id}",
                    delete_contents=True,
                    not_found_ok=True,
                )
            except Exception as cleanup_exc:
                print(
                    f"WARNING: failed to rollback dataset {resolved_id} after github_env write error: {cleanup_exc}",
                    file=sys.stderr,
                )
            raise

    return resolved_id


def cleanup_ci_dataset(client: bigquery.Client, dataset_id: str, owned: bool) -> bool:
    """Delete an owned CI fixture dataset; refuse unowned or non-prefixed datasets."""
    if not owned:
        print(f"Skipping cleanup for unowned dataset {dataset_id!r}.", file=sys.stderr)
        return False
    _validate_ci_dataset_id(dataset_id)
    client.delete_dataset(
        f"{client.project}.{dataset_id}",
        delete_contents=True,
        not_found_ok=False,
    )
    return True


def _require_fresh_output_dir(src_dir: Path, output_dir: Path) -> None:
    """Require output_dir does not exist/symlink and does not overlap src_dir."""
    if output_dir.exists() or output_dir.is_symlink():
        raise FileExistsError(f"Refusing to overwrite existing output path: {output_dir}")
    src_resolved = src_dir.resolve()
    out_resolved = output_dir.resolve(strict=False)
    if (
        out_resolved == src_resolved
        or out_resolved in src_resolved.parents
        or src_resolved in out_resolved.parents
    ):
        raise ValueError(f"Output directory {output_dir} overlaps input directory {src_dir}")


def _assert_no_forbidden_markers(file_path: Path) -> None:
    """Reject credential substrings before staging CI/Pages artifacts."""
    content = file_path.read_text(encoding="utf-8")
    for marker in _FORBIDDEN_DOC_MARKERS:
        if marker in content:
            raise AssertionError(f"Sensitive credential marker {marker!r} detected in {file_path.name}")


def _parse_utc_iso(raw_ts: str, label: str) -> datetime:
    """Parse an ISO-8601 UTC timestamp string."""
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        raise AssertionError(f"Missing UTC timestamp for {label}")
    parsed = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise AssertionError(f"Expected timezone-aware timestamp for {label}, got {raw_ts!r}")
    return parsed.astimezone(UTC)


def stage_pages_site(docs_target_dir: Path, output_dir: Path) -> dict[str, int]:
    """Validate generated `dbt docs` files and stage only clean static site assets."""
    _require_fresh_output_dir(docs_target_dir, output_dir)

    for filename in _PAGES_REQUIRED_FILES:
        src = docs_target_dir / filename
        if not src.is_file():
            raise FileNotFoundError(f"Required dbt docs artifact missing: {src}")

    catalog = json.loads((docs_target_dir / "catalog.json").read_text(encoding="utf-8"))
    node_count = len(catalog.get("nodes", {}))
    source_count = len(catalog.get("sources", {}))
    if node_count < 11 or source_count < 3:
        raise AssertionError(
            f"Incomplete catalog.json (nodes={node_count}, sources={source_count}); refusing to publish empty catalog"
        )

    for filename in _PAGES_REQUIRED_FILES:
        _assert_no_forbidden_markers(docs_target_dir / filename)

    output_dir.mkdir(parents=True, exist_ok=False)
    owns_output_dir = True
    try:
        for filename in _PAGES_REQUIRED_FILES:
            shutil.copy2(docs_target_dir / filename, output_dir / filename)
        (output_dir / ".nojekyll").write_text("", encoding="utf-8")
    except Exception:
        if owns_output_dir and output_dir.exists():
            try:
                shutil.rmtree(output_dir)
            except OSError as cleanup_exc:
                print(
                    f"WARNING: failed to clean up staged output directory {output_dir}: {cleanup_exc}",
                    file=sys.stderr,
                )
        raise
    return {"nodes": node_count, "sources": source_count}


def stage_ci_test_artifacts(
    test_target_dir: Path,
    output_dir: Path,
    github_repository: str,
    github_workflow: str,
    github_run_id: str,
    github_run_attempt: str,
    github_sha: str,
    github_ref: str,
    github_event_name: str,
) -> dict[str, str]:
    """Validate dev dbt test artifacts + GitHub provenance and stage into a fresh directory."""
    _require_fresh_output_dir(test_target_dir, output_dir)

    for filename in _CI_ARTIFACT_REQUIRED_FILES:
        src = test_target_dir / filename
        if not src.is_file():
            raise FileNotFoundError(f"Required dbt test artifact missing: {src}")
        _assert_no_forbidden_markers(src)

    if not _GITHUB_REPO_RE.fullmatch(github_repository):
        raise ValueError(f"Invalid GitHub repository {github_repository!r}")
    if not _GITHUB_DIGITS_RE.fullmatch(github_run_id):
        raise ValueError(f"Invalid GitHub run_id {github_run_id!r}")
    if not _GITHUB_DIGITS_RE.fullmatch(github_run_attempt):
        raise ValueError(f"Invalid GitHub run_attempt {github_run_attempt!r}")
    if not _GITHUB_SHA_RE.fullmatch(github_sha):
        raise ValueError(f"Invalid GitHub commit SHA {github_sha!r}")
    for label, value in (
        ("github_workflow", github_workflow),
        ("github_ref", github_ref),
        ("github_event_name", github_event_name),
    ):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Missing required GitHub metadata field {label}")

    manifest = json.loads((test_target_dir / "manifest.json").read_text(encoding="utf-8"))
    run_results = json.loads((test_target_dir / "run_results.json").read_text(encoding="utf-8"))

    mf_invocation = manifest.get("metadata", {}).get("invocation_id")
    rr_invocation = run_results.get("metadata", {}).get("invocation_id")
    if not rr_invocation or rr_invocation != mf_invocation:
        raise AssertionError(
            f"invocation_id mismatch between run_results ({rr_invocation!r}) and manifest ({mf_invocation!r})"
        )

    args = run_results.get("args", {})
    if args.get("which") not in {"test", "build"}:
        raise AssertionError(f"CI artifact command must be 'test' or 'build', got {args.get('which')!r}")
    if args.get("target") != "dev":
        raise AssertionError(f"CI artifact target must be 'dev', got {args.get('target')!r}")

    generated_dt = _parse_utc_iso(
        run_results.get("metadata", {}).get("generated_at", ""),
        "run_results.metadata.generated_at",
    )
    fmt = "%Y-%m-%dT%H:%M:%SZ" if generated_dt.microsecond == 0 else "%Y-%m-%dT%H:%M:%S.%fZ"
    ci_completed_at_utc = generated_dt.strftime(fmt)

    ci_metadata: dict[str, str] = {
        "github_repository": github_repository,
        "github_workflow": github_workflow,
        "github_run_id": github_run_id,
        "github_run_attempt": github_run_attempt,
        "github_sha": github_sha,
        "github_ref": github_ref,
        "github_event_name": github_event_name,
        "dbt_invocation_id": str(rr_invocation),
        "ci_completed_at_utc": ci_completed_at_utc,
    }

    output_dir.mkdir(parents=True, exist_ok=False)
    owns_output_dir = True
    try:
        for filename in _CI_ARTIFACT_REQUIRED_FILES:
            shutil.copy2(test_target_dir / filename, output_dir / filename)
        (output_dir / "ci_run_metadata.json").write_text(
            json.dumps(ci_metadata, indent=2) + "\n",
            encoding="utf-8",
        )
    except Exception:
        if owns_output_dir and output_dir.exists():
            try:
                shutil.rmtree(output_dir)
            except OSError as cleanup_exc:
                print(
                    f"WARNING: failed to clean up staged CI artifact directory {output_dir}: {cleanup_exc}",
                    file=sys.stderr,
                )
        raise
    return ci_metadata


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Manage isolated BigQuery CI fixture datasets and dbt docs Pages bundle.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    p_syntax = subparsers.add_parser("write-syntax-profiles", help="Write credential-free oauth profiles for dbt parse.")
    p_syntax.add_argument("--profiles-dir", type=Path, required=True)

    p_prov = subparsers.add_parser("provision", help="Create exclusive UUID CI dataset and service-account profiles.yml.")
    p_prov.add_argument("--profiles-dir", type=Path, required=True)
    p_prov.add_argument("--keyfile", type=Path, required=True)
    p_prov.add_argument("--dataset-id", type=str, default=None)
    p_prov.add_argument("--github-env", type=Path, default=None)

    p_clean = subparsers.add_parser("cleanup", help="Delete an owned CI fixture dataset.")
    p_clean.add_argument("--dataset-id", type=str, required=True)
    p_clean.add_argument("--keyfile", type=Path, default=None)
    p_clean.add_argument("--owned", type=str, required=True, choices=("true", "false"))

    p_pages = subparsers.add_parser("stage-pages", help="Validate catalog and stage clean GitHub Pages dbt docs files.")
    p_pages.add_argument("--docs-target-dir", type=Path, required=True)
    p_pages.add_argument("--output-dir", type=Path, required=True)

    p_ci_art = subparsers.add_parser(
        "stage-ci-artifacts",
        help="Validate dev dbt test artifacts and GitHub provenance into a fresh directory.",
    )
    p_ci_art.add_argument("--test-target-dir", type=Path, required=True)
    p_ci_art.add_argument("--output-dir", type=Path, required=True)
    p_ci_art.add_argument("--github-repository", type=str, required=True)
    p_ci_art.add_argument("--github-workflow", type=str, required=True)
    p_ci_art.add_argument("--github-run-id", type=str, required=True)
    p_ci_art.add_argument("--github-run-attempt", type=str, required=True)
    p_ci_art.add_argument("--github-sha", type=str, required=True)
    p_ci_art.add_argument("--github-ref", type=str, required=True)
    p_ci_art.add_argument("--github-event-name", type=str, required=True)

    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    if args.command == "write-syntax-profiles":
        path = write_syntax_profiles(args.profiles_dir)
        print(f"Wrote syntax profiles to {path}")
        return

    if args.command == "provision":
        client = _build_client(args.keyfile)
        created = provision_ci_environment(
            client=client,
            profiles_dir=args.profiles_dir,
            keyfile=args.keyfile,
            dataset_id=args.dataset_id,
            github_env_path=args.github_env,
        )
        print(f"Provisioned isolated CI fixture dataset: {client.project}.{created}")
        return

    if args.command == "cleanup":
        owned = args.owned == "true"
        if not owned:
            print(f"Skipping cleanup for unowned dataset {args.dataset_id!r}.", file=sys.stderr)
            return
        resolved_keyfile = args.keyfile or Path(os.environ["GOOGLE_APPLICATION_CREDENTIALS"])
        client = _build_client(resolved_keyfile)
        if cleanup_ci_dataset(client=client, dataset_id=args.dataset_id, owned=True):
            print(f"Deleted isolated CI fixture dataset: {client.project}.{args.dataset_id}")
        return

    if args.command == "stage-pages":
        counts = stage_pages_site(docs_target_dir=args.docs_target_dir, output_dir=args.output_dir)
        print(f"Staged dbt docs Pages bundle ({counts['nodes']} nodes, {counts['sources']} sources) -> {args.output_dir}")
        return

    if args.command == "stage-ci-artifacts":
        meta = stage_ci_test_artifacts(
            test_target_dir=args.test_target_dir,
            output_dir=args.output_dir,
            github_repository=args.github_repository,
            github_workflow=args.github_workflow,
            github_run_id=args.github_run_id,
            github_run_attempt=args.github_run_attempt,
            github_sha=args.github_sha,
            github_ref=args.github_ref,
            github_event_name=args.github_event_name,
        )
        print(
            f"Staged CI dev test artifacts (run_id={meta['github_run_id']}, "
            f"invocation_id={meta['dbt_invocation_id']}) -> {args.output_dir}"
        )
        return


if __name__ == "__main__":
    main()
