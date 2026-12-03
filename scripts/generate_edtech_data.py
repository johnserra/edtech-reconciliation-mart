"""Deterministic synthetic EdTech data generator and ground-truth manifest writer.

Generates ~485,000 raw operational rows across 24 months (2024-01 through 2025-12)
for LMS enrollments, Billing webhook deliveries, and CRM leads using a fixed seed
(`SEED = 20261202`) and exact integer-cents arithmetic.

Injects four realistic data-hygiene defects and records exact ground truth to
`docs/injected_defects_manifest.json`:
1. Duplicate webhook invoice deliveries (~2.5% of raw billing rows).
2. One-to-many installment fan-out (~35% of enrollments pay in 2-3 installments).
3. Orphan refunds (~1.2% of refund events; refunds only, split null/unknown ID).
4. Month-boundary timezone cutoff drift (~3% of enrollments across Istanbul + NY).
"""

from __future__ import annotations

import calendar
import csv
import hashlib
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

SEED = 20261202
EXTRACT_SNAPSHOT_UTC = datetime(2026, 3, 1, 0, 0, 0, tzinfo=UTC)

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = REPO_ROOT / "data" / "raw"
DOCS_DIR = REPO_ROOT / "docs"
MANIFEST_PATH = DOCS_DIR / "injected_defects_manifest.json"

N_STUDENTS = 48_000
N_ENROLLMENTS = 90_000
N_LEADS = 115_000

IST_TZ = ZoneInfo("Europe/Istanbul")
NYC_TZ = ZoneInfo("America/New_York")
TZ_MAP = {"Europe/Istanbul": IST_TZ, "America/New_York": NYC_TZ}

COURSES: list[tuple[str, str, int, int]] = [
    ("C01", "Data Analytics", 1200_00, 24),
    ("C02", "Data Analytics", 1500_00, 30),
    ("C03", "Data Analytics", 1800_00, 36),
    ("C04", "Business English", 900_00, 20),
    ("C05", "Business English", 1100_00, 24),
    ("C06", "Business English", 1300_00, 28),
    ("C07", "Interview Prep", 800_00, 16),
    ("C08", "Interview Prep", 1050_00, 20),
    ("C09", "Executive Comms", 1600_00, 24),
    ("C10", "Executive Comms", 2100_00, 32),
]

CHANNELS: list[str] = ["Organic Search", "LinkedIn", "YouTube", "Referral", "Paid Search"]
CHANNEL_WEIGHTS = np.array([0.24, 0.22, 0.18, 0.14, 0.22])
CHANNEL_COST_RANGES_CENTS: dict[str, tuple[int, int]] = {
    "Organic Search": (5_00, 35_00),
    "LinkedIn": (35_00, 110_00),
    "YouTube": (15_00, 65_00),
    "Referral": (10_00, 40_00),
    "Paid Search": (25_00, 95_00),
}
CHANNEL_NOISE_VARIANTS: dict[str, list[str]] = {
    "Organic Search": ["organic search", " Organic Search "],
    "LinkedIn": ["linkedin", " LINKEDIN "],
    "YouTube": ["youtube", "YouTube "],
    "Referral": ["referral", " REFERRAL"],
    "Paid Search": ["paid search", "Paid Search "],
}

MONTH_STARTS: list[datetime] = [
    datetime(year, month, 1, tzinfo=UTC)
    for year in (2024, 2025)
    for month in range(1, 13)
]


@dataclass(frozen=True)
class EnrollmentRecord:
    """In-memory representation of a generated LMS enrollment."""

    enrollment_id: str
    student_id: str
    course_id: str
    course_track: str
    cohort_id: str
    enrolled_at_local: str
    timezone_name: str
    list_tuition_cents: int
    enrollment_status: str
    lessons_completed: int
    total_lessons: int
    updated_at_utc: datetime
    enrolled_at_utc: datetime
    enrolled_month_utc: str
    enrolled_month_local: str
    is_boundary_drifted: bool


@dataclass(frozen=True)
class BillingEvent:
    """In-memory representation of a distinct billing business event."""

    invoice_event_id: str
    enrollment_id: str | None
    student_id: str
    event_type: str
    installment_number: int
    amount_cents: int
    currency: str
    event_timestamp_utc: datetime
    webhook_received_at_utc: datetime


@dataclass(frozen=True)
class LeadRecord:
    """In-memory representation of a generated CRM lead."""

    lead_id: str
    student_id: str | None
    raw_channel: str
    canonical_channel: str
    acquisition_cost_cents: int
    lead_created_at_utc: datetime
    converted_at_utc: datetime | None


def cents_to_str(cents: int) -> str:
    """Format exact integer cents as a two-decimal NUMERIC string."""
    return str((Decimal(cents) / Decimal(100)).quantize(Decimal("0.01")))


def fmt_utc(dt: datetime) -> str:
    """Format a UTC datetime as ISO-8601 Z string."""
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def month_str(dt: datetime) -> str:
    """Return YYYY-MM-01 date string for a UTC datetime."""
    return dt.astimezone(UTC).strftime("%Y-%m-01")


def next_month_start(dt: datetime) -> datetime:
    """Return the first day of the next UTC month."""
    if dt.month == 12:
        return datetime(dt.year + 1, 1, 1, tzinfo=UTC)
    return datetime(dt.year, dt.month + 1, 1, tzinfo=UTC)


def make_unambiguous_from_local(local_naive: datetime, tz_name: str) -> tuple[datetime, str, str]:
    """Convert civil local datetime to UTC, stabilizing DST transitions identically for both folds."""
    tz = TZ_MAP[tz_name]
    for _ in range(4):
        utc0 = local_naive.replace(tzinfo=tz, fold=0).astimezone(UTC)
        utc1 = local_naive.replace(tzinfo=tz, fold=1).astimezone(UTC)
        round_trip = utc0.astimezone(tz).replace(tzinfo=None)
        if utc0 == utc1 and round_trip == local_naive:
            return (
                utc0,
                local_naive.strftime("%Y-%m-%d %H:%M:%S"),
                local_naive.strftime("%Y-%m-01"),
            )
        local_naive = local_naive + timedelta(hours=2)
    raise ValueError(f"Failed to stabilize DST timestamp for {local_naive} in {tz_name}")


def split_cents(total_cents: int, parts: int) -> list[int]:
    """Split an integer cent amount into `parts` positive cents summing to total_cents."""
    base = total_cents // parts
    rem = total_cents % parts
    return [base + (1 if idx < rem else 0) for idx in range(parts)]


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def generate_enrollments(rng: np.random.Generator) -> list[EnrollmentRecord]:
    """Generate 90,000 deterministic LMS enrollments across 24 UTC months.

    Includes both ordinary non-drifted enrollments and ~3% drifted enrollments
    among local month-boundary calendar days (first or last day of local month).
    """
    student_ids = [f"STU_{i:06d}" for i in range(1, N_STUDENTS + 1)]
    assigned_students = rng.choice(student_ids, size=N_ENROLLMENTS, replace=True)
    course_indices = rng.integers(0, len(COURSES), size=N_ENROLLMENTS)
    month_indices = rng.integers(0, len(MONTH_STARTS), size=N_ENROLLMENTS)

    # ~14% of enrollments land on local month-boundary calendar days (day 1 or last day);
    # ~3.0% of those month-boundary enrollments cross UTC month boundaries in both directions.
    boundary_flags = rng.random(N_ENROLLMENTS) < 0.14
    boundary_drift_flags = rng.random(N_ENROLLMENTS) < 0.03
    tz_choices = rng.integers(0, 2, size=N_ENROLLMENTS)

    enrollments: list[EnrollmentRecord] = []
    for idx in range(N_ENROLLMENTS):
        enr_id = f"ENR_{idx + 1:06d}"
        stu_id = str(assigned_students[idx])
        course_id, course_track, list_tuition_cents, total_lessons = COURSES[int(course_indices[idx])]
        m_idx = int(month_indices[idx])
        m_start = MONTH_STARTS[m_idx]
        last_day_num = calendar.monthrange(m_start.year, m_start.month)[1]

        tz_name = "Europe/Istanbul" if tz_choices[idx] == 0 else "America/New_York"
        is_boundary_day = bool(boundary_flags[idx])
        is_drift_candidate = is_boundary_day and bool(boundary_drift_flags[idx])

        if is_drift_candidate and tz_name == "Europe/Istanbul":
            # Istanbul local 1st-of-month 00:05..02:55 shifts into prior UTC month; keep UTC >= 2024-01.
            if m_idx == 0:
                m_start = MONTH_STARTS[1]
            local_naive = datetime(
                m_start.year,
                m_start.month,
                1,
                hour=int(rng.integers(0, 3)),
                minute=int(rng.integers(5, 55)),
                second=int(rng.integers(0, 60)),
            )
        elif is_drift_candidate and tz_name == "America/New_York":
            # New York local last-day 20:05..23:55 shifts into next UTC month; keep UTC <= 2025-12.
            if m_idx == len(MONTH_STARTS) - 1:
                m_start = MONTH_STARTS[-2]
                last_day_num = calendar.monthrange(m_start.year, m_start.month)[1]
            local_naive = datetime(
                m_start.year,
                m_start.month,
                last_day_num,
                hour=int(rng.integers(20, 24)),
                minute=int(rng.integers(5, 60)),
                second=int(rng.integers(0, 60)),
            )
        elif is_boundary_day:
            # Ordinary non-drifted month-boundary enrollments on day 1 or last day at daytime local hours.
            b_day = 1 if int(rng.integers(0, 2)) == 0 else last_day_num
            local_naive = datetime(
                m_start.year,
                m_start.month,
                b_day,
                hour=int(rng.integers(8, 18)),
                minute=int(rng.integers(0, 60)),
                second=int(rng.integers(0, 60)),
            )
        else:
            # Interior calendar days (2 .. last_day_num - 1) across all 24 local hours.
            local_day = int(rng.integers(2, last_day_num))
            local_naive = datetime(
                m_start.year,
                m_start.month,
                local_day,
                hour=int(rng.integers(0, 24)),
                minute=int(rng.integers(0, 60)),
                second=int(rng.integers(0, 60)),
            )

        enrolled_at_utc, enrolled_at_local, enrolled_month_local = make_unambiguous_from_local(
            local_naive, tz_name
        )
        enrolled_month_utc = month_str(enrolled_at_utc)
        cohort_quarter = (enrolled_at_utc.month - 1) // 3 + 1
        cohort_wave = "A" if enrolled_at_utc.day <= 15 else "B"
        cohort_id = f"{enrolled_at_utc.year}-Q{cohort_quarter}-{cohort_wave}"

        # Status assigned initially; finalized later once billing payments/refunds are determined.
        enrollments.append(
            EnrollmentRecord(
                enrollment_id=enr_id,
                student_id=stu_id,
                course_id=course_id,
                course_track=course_track,
                cohort_id=cohort_id,
                enrolled_at_local=enrolled_at_local,
                timezone_name=tz_name,
                list_tuition_cents=list_tuition_cents,
                enrollment_status="active",
                lessons_completed=0,
                total_lessons=total_lessons,
                updated_at_utc=enrolled_at_utc,
                enrolled_at_utc=enrolled_at_utc,
                enrolled_month_utc=enrolled_month_utc,
                enrolled_month_local=enrolled_month_local,
                is_boundary_drifted=(enrolled_month_local != enrolled_month_utc),
            )
        )

    return enrollments


def generate_billing_and_finalize_enrollments(
    rng: np.random.Generator,
    enrollments: list[EnrollmentRecord],
) -> tuple[
    list[EnrollmentRecord],
    list[BillingEvent],
    list[BillingEvent],
    list[dict[str, Any]],
    dict[str, int],
]:
    """Generate billing events + defects #1/#2/#3 and finalize enrollment statuses."""
    finalized_enrollments: list[EnrollmentRecord] = []
    distinct_events: list[BillingEvent] = []
    matched_refunds: list[BillingEvent] = []
    orphan_events: list[BillingEvent] = []

    event_seq = 0

    def next_event_id(prefix: str) -> str:
        nonlocal event_seq
        event_seq += 1
        return f"{prefix}_{event_seq:07d}"

    multi_installment_paid_enrollments = 0

    for enr in enrollments:
        # Installment schedule: 60% 1-installment, 25% 2-installment, 15% 3-installment.
        plan_roll = float(rng.random())
        if plan_roll < 0.60:
            n_inst = 1
        elif plan_roll < 0.85:
            n_inst = 2
        else:
            n_inst = 3

        installment_cents = split_cents(enr.list_tuition_cents, n_inst)

        # ~15% of enrollments receive a discount on the final installment in enrolled_month_utc.
        discount_cents = 0
        if float(rng.random()) < 0.15:
            disc_rate = float(rng.choice([0.10, 0.15, 0.20]))
            discount_cents = -min(
                int(round(installment_cents[-1] * disc_rate)),
                installment_cents[-1] - 100,
            )

        net_due_per_inst = list(installment_cents)
        net_due_per_inst[-1] += discount_cents

        # Emit all gross invoice events in the exact UTC enrollment month.
        utc_month_end = next_month_start(enr.enrolled_at_utc) - timedelta(seconds=10)
        for inst_idx, inv_cents in enumerate(installment_cents, start=1):
            inv_ts = min(enr.enrolled_at_utc + timedelta(minutes=inst_idx), utc_month_end)
            distinct_events.append(
                BillingEvent(
                    invoice_event_id=next_event_id("INV"),
                    enrollment_id=enr.enrollment_id,
                    student_id=enr.student_id,
                    event_type="invoice",
                    installment_number=inst_idx,
                    amount_cents=inv_cents,
                    currency="USD",
                    event_timestamp_utc=inv_ts,
                    webhook_received_at_utc=inv_ts + timedelta(seconds=int(rng.integers(5, 90))),
                )
            )

        if discount_cents < 0:
            disc_ts = min(enr.enrolled_at_utc + timedelta(minutes=6), utc_month_end)
            distinct_events.append(
                BillingEvent(
                    invoice_event_id=next_event_id("DSC"),
                    enrollment_id=enr.enrollment_id,
                    student_id=enr.student_id,
                    event_type="discount",
                    installment_number=n_inst,
                    amount_cents=discount_cents,
                    currency="USD",
                    event_timestamp_utc=disc_ts,
                    webhook_received_at_utc=disc_ts + timedelta(seconds=int(rng.integers(5, 90))),
                )
            )

        # Payment behavior:
        # - ~3% unpaid ('dropped')
        # - For n_inst > 1: ~88% pay all installments (~0.40 * 0.88 = 35.2% overall multi-payment!),
        #   ~9% pay only installment 1, ~3% unpaid.
        pay_roll = float(rng.random())
        if pay_roll < 0.03:
            paid_installments = 0
        elif n_inst == 1:
            paid_installments = 1
        elif pay_roll < 0.12:
            paid_installments = 1
        else:
            paid_installments = n_inst

        if paid_installments >= 2:
            multi_installment_paid_enrollments += 1

        paid_events_for_enr: list[BillingEvent] = []
        last_activity_ts = enr.enrolled_at_utc + timedelta(minutes=10)

        for inst_idx in range(1, paid_installments + 1):
            if inst_idx == 1:
                pay_ts = enr.enrolled_at_utc + timedelta(minutes=15)
            else:
                pay_ts = min(
                    enr.enrolled_at_utc + timedelta(days=30 * (inst_idx - 1), hours=2),
                    EXTRACT_SNAPSHOT_UTC - timedelta(days=10),
                )
            pay_ev = BillingEvent(
                invoice_event_id=next_event_id("PAY"),
                enrollment_id=enr.enrollment_id,
                student_id=enr.student_id,
                event_type="payment",
                installment_number=inst_idx,
                amount_cents=net_due_per_inst[inst_idx - 1],
                currency="USD",
                event_timestamp_utc=pay_ts,
                webhook_received_at_utc=pay_ts + timedelta(seconds=int(rng.integers(10, 180))),
            )
            distinct_events.append(pay_ev)
            paid_events_for_enr.append(pay_ev)
            if pay_ts > last_activity_ts:
                last_activity_ts = pay_ts

        # Matched refunds (~7% of paid enrollments) and chargebacks (~0.8%).
        has_full_refund = False
        if paid_events_for_enr and float(rng.random()) < 0.07:
            target_pay = paid_events_for_enr[-1]
            refund_mode = float(rng.random())
            if refund_mode < 0.25 and target_pay.amount_cents >= 4000:
                # Two distinct partial refunds with identical amount & installment_number (Spec §3.1).
                part_cents = -(target_pay.amount_cents // 4)
                for r_idx, day_shift in enumerate((3, 6), start=1):
                    r_ts = min(
                        target_pay.event_timestamp_utc + timedelta(days=day_shift),
                        EXTRACT_SNAPSHOT_UTC - timedelta(days=1),
                    )
                    r_ev = BillingEvent(
                        invoice_event_id=next_event_id("REF"),
                        enrollment_id=enr.enrollment_id,
                        student_id=enr.student_id,
                        event_type="refund",
                        installment_number=target_pay.installment_number,
                        amount_cents=part_cents,
                        currency="USD",
                        event_timestamp_utc=r_ts,
                        webhook_received_at_utc=r_ts + timedelta(seconds=int(rng.integers(10, 120))),
                    )
                    distinct_events.append(r_ev)
                    matched_refunds.append(r_ev)
                    if r_ts > last_activity_ts:
                        last_activity_ts = r_ts
            else:
                # Single partial (50%) or full (100%) refund on target installment.
                is_full = refund_mode >= 0.70 and len(paid_events_for_enr) == 1
                ref_cents = -target_pay.amount_cents if is_full else -(target_pay.amount_cents // 2)
                has_full_refund = is_full
                r_ts = min(
                    target_pay.event_timestamp_utc + timedelta(days=int(rng.integers(2, 12))),
                    EXTRACT_SNAPSHOT_UTC - timedelta(days=1),
                )
                r_ev = BillingEvent(
                    invoice_event_id=next_event_id("REF"),
                    enrollment_id=enr.enrollment_id,
                    student_id=enr.student_id,
                    event_type="refund",
                    installment_number=target_pay.installment_number,
                    amount_cents=ref_cents,
                    currency="USD",
                    event_timestamp_utc=r_ts,
                    webhook_received_at_utc=r_ts + timedelta(seconds=int(rng.integers(10, 120))),
                )
                distinct_events.append(r_ev)
                matched_refunds.append(r_ev)
                if r_ts > last_activity_ts:
                    last_activity_ts = r_ts
        elif paid_events_for_enr and float(rng.random()) < 0.0085:
            target_pay = paid_events_for_enr[0]
            cb_cents = -max(100, target_pay.amount_cents // 2)
            cb_ts = min(
                target_pay.event_timestamp_utc + timedelta(days=int(rng.integers(5, 20))),
                EXTRACT_SNAPSHOT_UTC - timedelta(days=1),
            )
            cb_ev = BillingEvent(
                invoice_event_id=next_event_id("CHG"),
                enrollment_id=enr.enrollment_id,
                student_id=enr.student_id,
                event_type="chargeback",
                installment_number=target_pay.installment_number,
                amount_cents=cb_cents,
                currency="USD",
                event_timestamp_utc=cb_ts,
                webhook_received_at_utc=cb_ts + timedelta(seconds=int(rng.integers(10, 120))),
            )
            distinct_events.append(cb_ev)
            if cb_ts > last_activity_ts:
                last_activity_ts = cb_ts

        # Determine realistic enrollment_status and lesson completion.
        if paid_installments == 0:
            status = "dropped"
            lessons = int(rng.integers(0, 3))
        elif has_full_refund:
            status = "refunded"
            lessons = int(rng.integers(0, max(1, enr.total_lessons // 4)))
        else:
            st_roll = float(rng.random())
            if st_roll < 0.56:
                status = "completed"
                lessons = enr.total_lessons
            elif st_roll < 0.88:
                status = "active"
                lessons = int(rng.integers(1, enr.total_lessons))
            else:
                status = "dropped"
                lessons = int(rng.integers(1, max(2, enr.total_lessons // 2)))

        updated_at = min(
            last_activity_ts + timedelta(days=int(rng.integers(1, 15))),
            EXTRACT_SNAPSHOT_UTC - timedelta(minutes=5),
        )
        finalized_enrollments.append(
            EnrollmentRecord(
                enrollment_id=enr.enrollment_id,
                student_id=enr.student_id,
                course_id=enr.course_id,
                course_track=enr.course_track,
                cohort_id=enr.cohort_id,
                enrolled_at_local=enr.enrolled_at_local,
                timezone_name=enr.timezone_name,
                list_tuition_cents=enr.list_tuition_cents,
                enrollment_status=status,
                lessons_completed=lessons,
                total_lessons=enr.total_lessons,
                updated_at_utc=updated_at,
                enrolled_at_utc=enr.enrolled_at_utc,
                enrolled_month_utc=enr.enrolled_month_utc,
                enrolled_month_local=enr.enrolled_month_local,
                is_boundary_drifted=enr.is_boundary_drifted,
            )
        )

    # Defect #3: Orphan refunds (~1.2% of total refund events), refunds ONLY.
    n_orphans = max(1, int(round(len(matched_refunds) * 0.012 / (1.0 - 0.012))))
    for o_idx in range(n_orphans):
        stu_id = f"STU_{int(rng.integers(1, N_STUDENTS + 1)):06d}"
        enr_ref: str | None = None if o_idx % 2 == 0 else f"E_LEGACY_{o_idx + 1:05d}"
        m_start = MONTH_STARTS[int(rng.integers(1, len(MONTH_STARTS)))]
        o_ts = m_start + timedelta(
            days=int(rng.integers(1, 25)),
            hours=int(rng.integers(1, 22)),
            minutes=int(rng.integers(0, 60)),
        )
        o_cents = -int(rng.choice([1500, 2500, 3500, 5000, 7500, 10000]))
        o_ev = BillingEvent(
            invoice_event_id=next_event_id("ORPH"),
            enrollment_id=enr_ref,
            student_id=stu_id,
            event_type="refund",
            installment_number=1,
            amount_cents=o_cents,
            currency="USD",
            event_timestamp_utc=o_ts,
            webhook_received_at_utc=o_ts + timedelta(seconds=int(rng.integers(15, 120))),
        )
        distinct_events.append(o_ev)
        orphan_events.append(o_ev)

    # Defect #1: Duplicate webhook retries (~2.5% of total raw billing rows).
    n_retries = int(round(len(distinct_events) * 0.025 / (1.0 - 0.025)))
    retry_indices = rng.choice(len(distinct_events), size=n_retries, replace=False)
    retry_rows: list[BillingEvent] = []
    retry_manifest: list[dict[str, Any]] = []

    for r_idx in sorted(int(i) for i in retry_indices):
        orig = distinct_events[r_idx]
        delay_sec = int(rng.integers(180, 1200))
        replay_receipt = orig.webhook_received_at_utc + timedelta(seconds=delay_sec)
        retry_rows.append(
            BillingEvent(
                invoice_event_id=orig.invoice_event_id,
                enrollment_id=orig.enrollment_id,
                student_id=orig.student_id,
                event_type=orig.event_type,
                installment_number=orig.installment_number,
                amount_cents=orig.amount_cents,
                currency=orig.currency,
                event_timestamp_utc=orig.event_timestamp_utc,
                webhook_received_at_utc=replay_receipt,
            )
        )
        retry_manifest.append(
            {
                "invoice_event_id": orig.invoice_event_id,
                "event_type": orig.event_type,
                "event_month_utc": month_str(orig.event_timestamp_utc),
                "amount_usd": cents_to_str(orig.amount_cents),
                "original_receipt_utc": fmt_utc(orig.webhook_received_at_utc),
                "retry_receipt_utc": fmt_utc(replay_receipt),
            }
        )

    all_deliveries = distinct_events + retry_rows
    # Shuffle delivery order deterministically so retries are interleaved realistically.
    perm = rng.permutation(len(all_deliveries))
    shuffled_deliveries = [all_deliveries[int(i)] for i in perm]

    counts = {
        "distinct_events": len(distinct_events),
        "raw_deliveries": len(shuffled_deliveries),
        "excess_deliveries": len(retry_rows),
        "multi_installment_paid_enrollments": multi_installment_paid_enrollments,
        "matched_refund_events": len(matched_refunds),
        "orphan_refund_events": len(orphan_events),
    }
    return finalized_enrollments, distinct_events, shuffled_deliveries, retry_manifest, counts


def generate_leads(
    rng: np.random.Generator,
    enrollments: list[EnrollmentRecord],
) -> list[LeadRecord]:
    """Generate 115,000 CRM leads covering unconverted, converted, and multi-touch students."""
    first_enr_by_student: dict[str, datetime] = {}
    for enr in enrollments:
        prev = first_enr_by_student.get(enr.student_id)
        if prev is None or enr.enrolled_at_utc < prev:
            first_enr_by_student[enr.student_id] = enr.enrolled_at_utc

    all_students_sorted = sorted(first_enr_by_student.keys())
    # Attribute ~66% of enrolled students to CRM leads; ~34% remain Direct/Unattributed.
    n_attributed = int(round(len(all_students_sorted) * 0.66))
    attributed_indices = rng.choice(len(all_students_sorted), size=n_attributed, replace=False)
    attributed_students = [all_students_sorted[int(i)] for i in attributed_indices]

    # ~5% of attributed students have 2 converted leads to test earliest-conversion tie logic.
    n_multi_touch = int(round(len(attributed_students) * 0.05))
    converted_targets: list[tuple[str, int]] = [(stu, 1) for stu in attributed_students]
    for stu in attributed_students[:n_multi_touch]:
        converted_targets.append((stu, 2))

    assert len(converted_targets) < N_LEADS
    n_unconverted = N_LEADS - len(converted_targets)

    # Shuffle converted + unconverted positions deterministically.
    slots: list[tuple[str | None, int]] = converted_targets + [(None, 0)] * n_unconverted
    perm = rng.permutation(len(slots))

    leads: list[LeadRecord] = []
    for idx, slot_idx in enumerate(perm):
        lead_id = f"LEAD_{idx + 1:06d}"
        stu_id, touch_num = slots[int(slot_idx)]
        canon_ch = str(rng.choice(CHANNELS, p=CHANNEL_WEIGHTS))
        if float(rng.random()) < 0.02:
            raw_ch = str(rng.choice(CHANNEL_NOISE_VARIANTS[canon_ch]))
        else:
            raw_ch = canon_ch

        low_c, high_c = CHANNEL_COST_RANGES_CENTS[canon_ch]
        cost_cents = int(rng.integers(low_c, high_c + 1))

        if stu_id is None:
            m_start = MONTH_STARTS[int(rng.integers(0, len(MONTH_STARTS)))]
            created_utc = m_start + timedelta(
                days=int(rng.integers(0, 27)),
                hours=int(rng.integers(0, 24)),
                minutes=int(rng.integers(0, 60)),
            )
            converted_utc = None
        else:
            first_enr = first_enr_by_student[stu_id]
            # Ensure conversion occurs in [2024-01-01, first_enr - 1 min] with touch 2 strictly later.
            max_conv = max(datetime(2024, 1, 1, 0, 5, tzinfo=UTC), first_enr - timedelta(minutes=1))
            if touch_num == 1:
                conv_offset_min = int(rng.integers(1, min(60 * 24 * 14, max(2, int((max_conv - datetime(2024, 1, 1, tzinfo=UTC)).total_seconds() // 60)))))
                converted_utc = max(datetime(2024, 1, 1, 0, 2, tzinfo=UTC), max_conv - timedelta(minutes=conv_offset_min))
            else:
                converted_utc = max_conv
            created_offset_min = int(rng.integers(5, 60 * 24 * 21))
            created_utc = max(
                datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
                converted_utc - timedelta(minutes=created_offset_min),
            )
            if converted_utc <= created_utc:
                converted_utc = created_utc + timedelta(minutes=1)

        leads.append(
            LeadRecord(
                lead_id=lead_id,
                student_id=stu_id,
                raw_channel=raw_ch,
                canonical_channel=canon_ch,
                acquisition_cost_cents=cost_cents,
                lead_created_at_utc=created_utc,
                converted_at_utc=converted_utc,
            )
        )

    return leads


def write_csvs(
    enrollments: list[EnrollmentRecord],
    deliveries: list[BillingEvent],
    leads: list[LeadRecord],
) -> dict[str, dict[str, Any]]:
    """Write the three raw CSV files and return row counts and SHA-256 digests."""
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    meta: dict[str, dict[str, Any]] = {}

    lms_path = RAW_DATA_DIR / "raw_lms_enrollments.csv"
    with lms_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "enrollment_id",
                "student_id",
                "course_id",
                "course_track",
                "cohort_id",
                "enrolled_at_local",
                "timezone_name",
                "list_tuition_usd",
                "enrollment_status",
                "lessons_completed",
                "total_lessons",
                "updated_at_utc",
            ]
        )
        for row in enrollments:
            writer.writerow(
                [
                    row.enrollment_id,
                    row.student_id,
                    row.course_id,
                    row.course_track,
                    row.cohort_id,
                    row.enrolled_at_local,
                    row.timezone_name,
                    cents_to_str(row.list_tuition_cents),
                    row.enrollment_status,
                    row.lessons_completed,
                    row.total_lessons,
                    fmt_utc(row.updated_at_utc),
                ]
            )
    meta["raw_lms_enrollments"] = {"rows": len(enrollments), "sha256": sha256_file(lms_path)}

    bill_path = RAW_DATA_DIR / "raw_billing_invoices.csv"
    with bill_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "invoice_event_id",
                "enrollment_id",
                "student_id",
                "event_type",
                "installment_number",
                "amount_usd",
                "currency",
                "event_timestamp_utc",
                "webhook_received_at_utc",
            ]
        )
        for row in deliveries:
            writer.writerow(
                [
                    row.invoice_event_id,
                    row.enrollment_id or "",
                    row.student_id,
                    row.event_type,
                    row.installment_number,
                    cents_to_str(row.amount_cents),
                    row.currency,
                    fmt_utc(row.event_timestamp_utc),
                    fmt_utc(row.webhook_received_at_utc),
                ]
            )
    meta["raw_billing_invoices"] = {"rows": len(deliveries), "sha256": sha256_file(bill_path)}

    leads_path = RAW_DATA_DIR / "raw_crm_leads.csv"
    with leads_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "lead_id",
                "student_id",
                "acquisition_channel",
                "acquisition_cost_usd",
                "lead_created_at_utc",
                "converted_at_utc",
            ]
        )
        for row in leads:
            writer.writerow(
                [
                    row.lead_id,
                    row.student_id or "",
                    row.raw_channel,
                    cents_to_str(row.acquisition_cost_cents),
                    fmt_utc(row.lead_created_at_utc),
                    fmt_utc(row.converted_at_utc) if row.converted_at_utc is not None else "",
                ]
            )
    meta["raw_crm_leads"] = {"rows": len(leads), "sha256": sha256_file(leads_path)}

    return meta


def compute_manifest(
    enrollments: list[EnrollmentRecord],
    distinct_events: list[BillingEvent],
    retry_manifest: list[dict[str, Any]],
    leads: list[LeadRecord],
    counts: dict[str, int],
    file_meta: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Compute exact ground-truth reconciliation metrics directly from business objects."""
    enr_by_id = {enr.enrollment_id: enr for enr in enrollments}
    payment_counts_by_enr: dict[str, int] = defaultdict(int)
    retry_counts_by_event: dict[str, int] = defaultdict(int)
    for item in retry_manifest:
        retry_counts_by_event[item["invoice_event_id"]] += 1

    for ev in distinct_events:
        if ev.event_type == "payment" and ev.enrollment_id in enr_by_id:
            payment_counts_by_enr[ev.enrollment_id] += 1

    monthly: dict[tuple[str, str], dict[str, int]] = defaultdict(
        lambda: {
            "new_enrollments": 0,
            "naive_join_tuition_cents": 0,
            "list_tuition_cents": 0,
            "local_tuition_cents": 0,
            "gross_invoiced_cents": 0,
            "discount_cents": 0,
            "gross_paid_cents": 0,
            "refund_cents": 0,
            "chargeback_cents": 0,
            "orphan_event_count": 0,
            "orphan_refund_cents": 0,
            "excess_delivery_count": 0,
        }
    )

    total_list_tuition_cents = 0
    total_naive_tuition_cents = 0
    eligible_boundary_count = 0
    ist_to_prior_utc = 0
    nyc_to_next_utc = 0
    active_count = 0
    completed_count = 0

    for enr in enrollments:
        total_list_tuition_cents += enr.list_tuition_cents
        if enr.enrollment_status == "active":
            active_count += 1
        elif enr.enrollment_status == "completed":
            completed_count += 1

        dt_local = datetime.strptime(enr.enrolled_at_local, "%Y-%m-%d %H:%M:%S")
        local_last_day = calendar.monthrange(dt_local.year, dt_local.month)[1]
        is_local_boundary = dt_local.day == 1 or dt_local.day == local_last_day
        if is_local_boundary:
            eligible_boundary_count += 1

        if enr.is_boundary_drifted:
            if not is_local_boundary:
                raise AssertionError(f"Drifted enrollment {enr.enrollment_id} not on local boundary day")
            if enr.timezone_name == "Europe/Istanbul":
                ist_to_prior_utc += 1
            else:
                nyc_to_next_utc += 1

        utc_key = (enr.enrolled_month_utc, enr.course_track)
        monthly[utc_key]["new_enrollments"] += 1
        monthly[utc_key]["list_tuition_cents"] += enr.list_tuition_cents

        fanout_mult = max(1, payment_counts_by_enr.get(enr.enrollment_id, 0))
        naive_cents = enr.list_tuition_cents * fanout_mult
        monthly[utc_key]["naive_join_tuition_cents"] += naive_cents
        total_naive_tuition_cents += naive_cents

        local_key = (enr.enrolled_month_local, enr.course_track)
        monthly[local_key]["local_tuition_cents"] += enr.list_tuition_cents

    orphan_records: list[dict[str, Any]] = []
    total_net_cash_cents = 0

    for ev in distinct_events:
        matched_enr = enr_by_id.get(ev.enrollment_id) if ev.enrollment_id else None
        track = matched_enr.course_track if matched_enr is not None else "Unassigned"
        ev_month = month_str(ev.event_timestamp_utc)
        m_key = (ev_month, track)

        if ev.event_type == "invoice":
            monthly[m_key]["gross_invoiced_cents"] += ev.amount_cents
        elif ev.event_type == "discount":
            monthly[m_key]["discount_cents"] += ev.amount_cents
        elif ev.event_type == "payment":
            monthly[m_key]["gross_paid_cents"] += ev.amount_cents
            total_net_cash_cents += ev.amount_cents
        elif ev.event_type == "refund":
            monthly[m_key]["refund_cents"] += ev.amount_cents
            total_net_cash_cents += ev.amount_cents
        elif ev.event_type == "chargeback":
            monthly[m_key]["chargeback_cents"] += ev.amount_cents
            total_net_cash_cents += ev.amount_cents

        monthly[m_key]["excess_delivery_count"] += retry_counts_by_event.get(ev.invoice_event_id, 0)

        if matched_enr is None:
            reason = "missing_enrollment_id" if ev.enrollment_id is None else "unknown_enrollment_id"
            monthly[m_key]["orphan_event_count"] += 1
            monthly[m_key]["orphan_refund_cents"] += ev.amount_cents
            orphan_records.append(
                {
                    "invoice_event_id": ev.invoice_event_id,
                    "orphan_reason_code": reason,
                    "course_track": "Unassigned",
                    "event_type": ev.event_type,
                    "event_month_utc": ev_month,
                    "amount_usd": cents_to_str(ev.amount_cents),
                }
            )

    expected_monthly_rows: list[dict[str, Any]] = []
    for (m_utc, track) in sorted(monthly.keys()):
        d = monthly[(m_utc, track)]
        unpaid_change = d["gross_invoiced_cents"] + d["discount_cents"] - d["gross_paid_cents"]
        net_cash = d["gross_paid_cents"] + d["refund_cents"] + d["chargeback_cents"]
        fanout_over = d["naive_join_tuition_cents"] - d["list_tuition_cents"]
        local_minus_utc = d["local_tuition_cents"] - d["list_tuition_cents"]
        bridge_pred = d["list_tuition_cents"] + d["discount_cents"] - unpaid_change + d["refund_cents"] + d["chargeback_cents"]
        residual = net_cash - bridge_pred
        if abs(residual) > 1 or d["orphan_event_count"] > 0:
            status = "action_required"
        elif net_cash != d["list_tuition_cents"]:
            status = "variance_explained"
        else:
            status = "reconciled"

        expected_monthly_rows.append(
            {
                "reconciliation_month_utc": m_utc,
                "course_track": track,
                "new_enrollments": d["new_enrollments"],
                "naive_join_tuition_usd": cents_to_str(d["naive_join_tuition_cents"]),
                "list_tuition_usd": cents_to_str(d["list_tuition_cents"]),
                "installment_fanout_overstatement_usd": cents_to_str(fanout_over),
                "discount_usd": cents_to_str(d["discount_cents"]),
                "unpaid_change_usd": cents_to_str(unpaid_change),
                "refund_usd": cents_to_str(d["refund_cents"]),
                "chargeback_usd": cents_to_str(d["chargeback_cents"]),
                "net_cash_usd": cents_to_str(net_cash),
                "local_minus_utc_tuition_usd": cents_to_str(local_minus_utc),
                "bridge_residual_usd": cents_to_str(residual),
                "orphan_event_count": d["orphan_event_count"],
                "orphan_refund_usd": cents_to_str(d["orphan_refund_cents"]),
                "excess_delivery_count": d["excess_delivery_count"],
                "reconciliation_status": status,
            }
        )

    # Lead cohort ground truth: attribute each converted student's earliest conversion (tie-broken by lead_id).
    earliest_by_student: dict[str, tuple[datetime, str]] = {}
    for lead in leads:
        if lead.converted_at_utc is not None and lead.student_id is not None:
            candidate = (lead.converted_at_utc, lead.lead_id)
            prev = earliest_by_student.get(lead.student_id)
            if prev is None or candidate < prev:
                earliest_by_student[lead.student_id] = candidate

    first_lead_ids = {lead_id for (_, lead_id) in earliest_by_student.values()}
    lead_cohorts: dict[tuple[str, str], dict[str, int]] = defaultdict(
        lambda: {
            "lead_count": 0,
            "converted_lead_count": 0,
            "newly_acquired_student_count": 0,
            "total_acquisition_cost_cents": 0,
        }
    )
    for lead in leads:
        key = (month_str(lead.lead_created_at_utc), lead.canonical_channel)
        lead_cohorts[key]["lead_count"] += 1
        if lead.converted_at_utc is not None:
            lead_cohorts[key]["converted_lead_count"] += 1
        if lead.lead_id in first_lead_ids:
            lead_cohorts[key]["newly_acquired_student_count"] += 1
        lead_cohorts[key]["total_acquisition_cost_cents"] += lead.acquisition_cost_cents

    expected_lead_rows = [
        {
            "lead_created_month_utc": m_utc,
            "acquisition_channel": ch,
            "lead_count": vals["lead_count"],
            "converted_lead_count": vals["converted_lead_count"],
            "newly_acquired_student_count": vals["newly_acquired_student_count"],
            "total_acquisition_cost_usd": cents_to_str(vals["total_acquisition_cost_cents"]),
        }
        for (m_utc, ch), vals in sorted(lead_cohorts.items())
    ]

    total_refund_events = counts["matched_refund_events"] + counts["orphan_refund_events"]
    total_orphan_cents = sum(ev.amount_cents for ev in distinct_events if ev.enrollment_id not in enr_by_id)
    matched_cash_cents = total_net_cash_cents - total_orphan_cents

    return {
        "generator_metadata": {
            "seed": SEED,
            "extract_snapshot_utc": fmt_utc(EXTRACT_SNAPSHOT_UTC),
            "tables": file_meta,
            "total_raw_rows": sum(item["rows"] for item in file_meta.values()),
        },
        "defect_summary": {
            "defect_1_duplicate_webhooks": {
                "excess_delivery_count": counts["excess_deliveries"],
                "distinct_events": counts["distinct_events"],
                "raw_deliveries": counts["raw_deliveries"],
                "retry_share_of_raw_rows": round(counts["excess_deliveries"] / counts["raw_deliveries"], 6),
            },
            "defect_2_installment_fanout": {
                "multi_installment_paid_enrollments": counts["multi_installment_paid_enrollments"],
                "share_of_enrollments": round(counts["multi_installment_paid_enrollments"] / len(enrollments), 6),
                "naive_join_tuition_usd": cents_to_str(total_naive_tuition_cents),
                "grain_safe_list_tuition_usd": cents_to_str(total_list_tuition_cents),
                "list_tuition_overstatement_usd": cents_to_str(total_naive_tuition_cents - total_list_tuition_cents),
                "overstatement_pct": round(
                    (total_naive_tuition_cents - total_list_tuition_cents) / total_list_tuition_cents,
                    6,
                ),
            },
            "defect_3_orphan_refunds": {
                "orphan_refund_event_count": counts["orphan_refund_events"],
                "total_refund_events": total_refund_events,
                "share_of_refund_events": round(counts["orphan_refund_events"] / total_refund_events, 6),
                "orphan_refund_usd": cents_to_str(total_orphan_cents),
            },
            "defect_4_month_boundary_timezone_drift": {
                "eligible_month_boundary_enrollments": eligible_boundary_count,
                "ordinary_non_drifted_boundary_enrollments": eligible_boundary_count - (ist_to_prior_utc + nyc_to_next_utc),
                "total_drifted_enrollments": ist_to_prior_utc + nyc_to_next_utc,
                "istanbul_local_first_day_to_prior_utc": ist_to_prior_utc,
                "new_york_local_last_day_to_next_utc": nyc_to_next_utc,
                "share_of_month_boundary_enrollments": round(
                    (ist_to_prior_utc + nyc_to_next_utc) / eligible_boundary_count, 6
                ),
                "share_of_all_enrollments": round((ist_to_prior_utc + nyc_to_next_utc) / len(enrollments), 6),
            },
        },
        "expected_kpi_totals": {
            "total_enrollments": len(enrollments),
            "current_active_enrollments": active_count,
            "completed_enrollments": completed_count,
            "completion_rate": round(completed_count / len(enrollments), 6),
            "grain_safe_list_tuition_usd": cents_to_str(total_list_tuition_cents),
            "matched_lifetime_net_cash_usd": cents_to_str(matched_cash_cents),
            "total_net_cash_including_orphans_usd": cents_to_str(total_net_cash_cents),
            "total_leads": len(leads),
            "newly_acquired_students": len(first_lead_ids),
            "total_acquisition_cost_usd": cents_to_str(sum(lead.acquisition_cost_cents for lead in leads)),
        },
        "expected_monthly_reconciliation": expected_monthly_rows,
        "expected_lead_cohorts": expected_lead_rows,
        "orphan_events": sorted(orphan_records, key=lambda r: r["invoice_event_id"]),
        "injected_webhook_retries": retry_manifest,
    }


def main() -> None:
    rng = np.random.default_rng(SEED)
    enrollments = generate_enrollments(rng)
    final_enrollments, distinct_events, all_deliveries, retry_manifest, counts = (
        generate_billing_and_finalize_enrollments(rng, enrollments)
    )
    leads = generate_leads(rng, final_enrollments)
    file_meta = write_csvs(final_enrollments, all_deliveries, leads)
    manifest = compute_manifest(
        final_enrollments,
        distinct_events,
        retry_manifest,
        leads,
        counts,
        file_meta,
    )

    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    print(f"Generated {manifest['generator_metadata']['total_raw_rows']:,} raw rows across 3 CSVs.")
    print(f"Manifest written to {MANIFEST_PATH} (sha256={sha256_file(MANIFEST_PATH)})")
    print(json.dumps(manifest["defect_summary"], indent=2))


if __name__ == "__main__":
    main()
