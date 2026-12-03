"""Shared BigQuery client and explicit raw source schema helpers."""

from __future__ import annotations

import os
from pathlib import Path

from google.cloud import bigquery
from google.oauth2 import service_account

DEFAULT_PROJECT = (os.environ.get("GCP_PROJECT_ID") or "").strip() or "johnserra"
DEFAULT_LOCATION = "US"
RAW_DATASET = "raw_edtech"
ANALYTICS_DATASET = "analytics_edtech"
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
    """Resolve BigQuery service account key path from environment or default key location."""
    keyfile = Path(os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", DEFAULT_KEYFILE))
    if not keyfile.exists():
        raise FileNotFoundError(f"Service account key not found at {keyfile}")
    return keyfile


def build_client() -> bigquery.Client:
    """Create an authenticated BigQuery client."""
    credentials = service_account.Credentials.from_service_account_file(str(resolve_keyfile()))
    return bigquery.Client(project=DEFAULT_PROJECT, credentials=credentials, location=DEFAULT_LOCATION)
