"""Stream verified CSV mart exports into a schema-typed OOXML `.xlsx` workbook.

Built exclusively with Python's standard library (`zipfile`, `csv`, `xml`) so
Tableau Public Web Authoring can ingest all six schema-typed tables in a single
drag-and-drop upload (`edtech_reconciliation_tableau.xlsx`) without extra runtime
dependencies.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
import sys
import uuid
import zipfile
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape

XLSX_FILENAME = "edtech_reconciliation_tableau.xlsx"

_EXCEL_EPOCH = date(1899, 12, 30)
_MIN_EXCEL_DATE = date(1900, 3, 1)
_SERIAL_QUANT = Decimal("0.00000000001")
_SECONDS_PER_DAY = Decimal(86400)
_MICROSECONDS_PER_SECOND = Decimal(1_000_000)
_ILLEGAL_XML_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")

SheetSpec = tuple[str, str, Sequence[tuple[str, str]]]


def _col_letter(col_idx_0: int) -> str:
    """Convert zero-based column index to Excel column letters (0 -> A, 26 -> AA)."""
    if col_idx_0 < 0:
        raise ValueError(f"Column index must be non-negative, got {col_idx_0}")
    letters: list[str] = []
    idx = col_idx_0
    while True:
        idx, rem = divmod(idx, 26)
        letters.append(chr(ord("A") + rem))
        if idx == 0:
            break
        idx -= 1
    return "".join(reversed(letters))


def _escape_xml_text(raw: str, label: str) -> str:
    if _ILLEGAL_XML_CHARS_RE.search(raw):
        raise ValueError(f"Illegal XML 1.0 control character in {label}: {raw!r}")
    return escape(raw, {"\r": "&#xD;"})


def _format_decimal_plain(value: Decimal) -> str:
    if value == 0:
        return "0"
    rendered = format(value, "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    return rendered or "0"


def _datetime_to_excel_serial(dt_val: datetime, label: str) -> str:
    if dt_val.date() < _MIN_EXCEL_DATE:
        raise ValueError(
            f"Pre-1900-03-01 date rejected to avoid Excel leap-year serial skew in {label}: {dt_val.isoformat()}"
        )
    day_serial = Decimal((dt_val.date() - _EXCEL_EPOCH).days)
    seconds = Decimal(dt_val.hour * 3600 + dt_val.minute * 60 + dt_val.second) + (
        Decimal(dt_val.microsecond) / _MICROSECONDS_PER_SECOND
    )
    serial = (day_serial + (seconds / _SECONDS_PER_DAY)).quantize(_SERIAL_QUANT, rounding=ROUND_HALF_UP)
    return _format_decimal_plain(serial)


def _serialize_cell_xml(coord: str, raw: str, bq_type: str, col_name: str) -> str | None:
    """Serialize one CSV cell into SpreadsheetML `<c ...>` or None when null/empty."""
    if raw == "":
        return None

    if bq_type == "STRING":
        escaped = _escape_xml_text(raw, col_name)
        space_attr = (
            ' xml:space="preserve"'
            if raw != raw.strip() or any(ch in raw for ch in ("\n", "\r", "\t", "\u2028", "\u2029"))
            else ""
        )
        return f'<c r="{coord}" t="inlineStr"><is><t{space_attr}>{escaped}</t></is></c>'

    if bq_type == "BOOL":
        if raw == "true":
            return f'<c r="{coord}" t="b"><v>1</v></c>'
        if raw == "false":
            return f'<c r="{coord}" t="b"><v>0</v></c>'
        raise ValueError(f"Expected 'true' or 'false' for BOOL column {col_name}, got {raw!r}")

    if bq_type == "INT64":
        return f'<c r="{coord}"><v>{int(raw)}</v></c>'

    if bq_type == "NUMERIC":
        dec = Decimal(raw)
        if dec == 0:
            dec = Decimal("0")
        return f'<c r="{coord}"><v>{format(dec, "f")}</v></c>'

    if bq_type == "DATE":
        parsed_date = date.fromisoformat(raw)
        if parsed_date < _MIN_EXCEL_DATE:
            raise ValueError(
                f"Pre-1900-03-01 date rejected to avoid Excel leap-year serial skew in {col_name}: {raw!r}"
            )
        serial_days = (parsed_date - _EXCEL_EPOCH).days
        return f'<c r="{coord}" s="1"><v>{serial_days}</v></c>'

    if bq_type == "DATETIME":
        parsed_dt = datetime.fromisoformat(raw.strip().replace(" ", "T"))
        if parsed_dt.tzinfo is not None:
            raise ValueError(f"Expected naive DATETIME string for {col_name}, got {raw!r}")
        return f'<c r="{coord}" s="2"><v>{_datetime_to_excel_serial(parsed_dt, col_name)}</v></c>'

    if bq_type == "TIMESTAMP":
        parsed_ts = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        if parsed_ts.tzinfo is None:
            raise ValueError(f"Expected timezone-aware TIMESTAMP string for {col_name}, got {raw!r}")
        dt_utc = parsed_ts.astimezone(UTC).replace(tzinfo=None)
        return f'<c r="{coord}" s="2"><v>{_datetime_to_excel_serial(dt_utc, col_name)}</v></c>'

    raise ValueError(f"Unsupported BigQuery column type {bq_type!r} for {col_name}")


def _build_content_types_xml(sheet_count: int) -> str:
    overrides = "\n".join(
        f'  <Override PartName="/xl/worksheets/sheet{i}.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        for i in range(1, sheet_count + 1)
    )
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">\n'
        '  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>\n'
        '  <Default Extension="xml" ContentType="application/xml"/>\n'
        '  <Override PartName="/xl/workbook.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>\n'
        '  <Override PartName="/xl/styles.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>\n'
        f"{overrides}\n"
        "</Types>\n"
    )


def _build_root_rels_xml() -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">\n'
        '  <Relationship Id="rId1" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
        'Target="xl/workbook.xml"/>\n'
        "</Relationships>\n"
    )


def _build_workbook_xml(sheet_names: Sequence[str]) -> str:
    sheet_elems = "\n".join(
        f'    <sheet name="{escape(name)}" sheetId="{idx}" r:id="rId{idx}"/>'
        for idx, name in enumerate(sheet_names, start=1)
    )
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">\n'
        "  <sheets>\n"
        f"{sheet_elems}\n"
        "  </sheets>\n"
        "</workbook>\n"
    )


def _build_workbook_rels_xml(sheet_count: int) -> str:
    sheet_rels = "\n".join(
        f'  <Relationship Id="rId{idx}" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
        f'Target="worksheets/sheet{idx}.xml"/>'
        for idx in range(1, sheet_count + 1)
    )
    style_rid = sheet_count + 1
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">\n'
        f"{sheet_rels}\n"
        f'  <Relationship Id="rId{style_rid}" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" '
        'Target="styles.xml"/>\n'
        "</Relationships>\n"
    )


def _build_styles_xml() -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">\n'
        '  <numFmts count="2">\n'
        '    <numFmt numFmtId="164" formatCode="yyyy-mm-dd"/>\n'
        '    <numFmt numFmtId="165" formatCode="yyyy-mm-dd hh:mm:ss"/>\n'
        "  </numFmts>\n"
        '  <fonts count="2">\n'
        '    <font><sz val="11"/><name val="Calibri"/></font>\n'
        '    <font><b/><sz val="11"/><name val="Calibri"/></font>\n'
        "  </fonts>\n"
        '  <fills count="2">\n'
        '    <fill><patternFill patternType="none"/></fill>\n'
        '    <fill><patternFill patternType="gray125"/></fill>\n'
        "  </fills>\n"
        '  <borders count="1">\n'
        "    <border><left/><right/><top/><bottom/><diagonal/></border>\n"
        "  </borders>\n"
        '  <cellStyleXfs count="1">\n'
        '    <xf numFmtId="0" fontId="0" fillId="0" borderId="0"/>\n'
        "  </cellStyleXfs>\n"
        '  <cellXfs count="4">\n'
        '    <xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>\n'
        '    <xf numFmtId="164" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>\n'
        '    <xf numFmtId="165" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>\n'
        '    <xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1"/>\n'
        "  </cellXfs>\n"
        '  <cellStyles count="1">\n'
        '    <cellStyle name="Normal" xfId="0" builtinId="0"/>\n'
        "  </cellStyles>\n"
        "</styleSheet>\n"
    )


class _HashingBinaryReader(io.RawIOBase):
    """Raw binary stream wrapper that updates a SHA-256 digest on every byte read."""

    def __init__(self, raw_stream: Any, digest: Any) -> None:
        self._raw = raw_stream
        self._digest = digest

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int:
        n = self._raw.readinto(b)
        if not n:
            return 0
        with memoryview(b)[:n] as view:
            self._digest.update(view)
        return n


def _stream_csv_to_worksheet(
    zf: zipfile.ZipFile,
    entry_name: str,
    csv_path: Path,
    columns: Sequence[tuple[str, str]],
) -> tuple[int, list[str], str]:
    """Stream one CSV once through standard TextIOWrapper + SHA-256 digest into worksheet XML."""
    expected_headers = [col for col, _ in columns]
    col_letters = [_col_letter(i) for i in range(len(columns))]
    data_row_count = 0
    digest = hashlib.sha256()

    with (
        csv_path.open("rb", buffering=0) as raw_handle,
        zf.open(entry_name, "w", force_zip64=True) as zip_stream,
    ):
        buffered = io.BufferedReader(_HashingBinaryReader(raw_handle, digest), buffer_size=65536)
        text_handle = io.TextIOWrapper(buffered, encoding="utf-8", newline="")
        writer = io.TextIOWrapper(zip_stream, encoding="utf-8", newline="\n")
        try:
            reader = csv.reader(text_handle)
            header = next(reader, None)
            if header is None or header != expected_headers:
                raise AssertionError(
                    f"CSV header mismatch in {csv_path.name}: expected {expected_headers}, got {header}"
                )

            writer.write(
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
                '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">\n'
                "  <sheetData>\n"
            )

            header_cells = "".join(
                f'<c r="{col_letters[idx]}1" s="3" t="inlineStr"><is><t>{_escape_xml_text(col_name, col_name)}</t></is></c>'
                for idx, (col_name, _) in enumerate(columns)
            )
            writer.write(f'    <row r="1">{header_cells}</row>\n')

            for row_num, row in enumerate(reader, start=2):
                if len(row) != len(columns):
                    raise AssertionError(
                        f"Column count mismatch on {csv_path.name} row {row_num}: "
                        f"expected {len(columns)}, got {len(row)}"
                    )
                cell_parts: list[str] = []
                for col_idx, raw_val in enumerate(row):
                    col_name, col_type = columns[col_idx]
                    cell_xml = _serialize_cell_xml(
                        f"{col_letters[col_idx]}{row_num}",
                        raw_val,
                        col_type,
                        col_name,
                    )
                    if cell_xml is not None:
                        cell_parts.append(cell_xml)
                writer.write(f'    <row r="{row_num}">{"".join(cell_parts)}</row>\n')
                data_row_count += 1

            writer.write("  </sheetData>\n</worksheet>\n")
        finally:
            text_handle.detach()
            buffered.detach()
            writer.flush()
            writer.detach()

    return data_row_count, header, digest.hexdigest()


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_xlsx_bundle(
    source_dir: Path,
    output_path: Path,
    sheet_specs: Sequence[SheetSpec],
    expected_manifest_files: Mapping[str, Mapping[str, Any]] | None = None,
    cleanup_warnings_out: list[str] | None = None,
) -> dict[str, Any]:
    """Stream CSV exports in `source_dir` into a single fresh multi-sheet `.xlsx` workbook."""
    if not sheet_specs:
        raise ValueError("sheet_specs must be non-empty")
    if output_path.exists() or output_path.is_symlink():
        raise FileExistsError(f"Refusing to overwrite existing output path: {output_path}")

    seen_names: set[str] = set()
    for sheet_name, csv_filename, _ in sheet_specs:
        if not (1 <= len(sheet_name) <= 31):
            raise ValueError(f"Excel worksheet name must be 1..31 chars, got {sheet_name!r}")
        if sheet_name in seen_names:
            raise ValueError(f"Duplicate worksheet name: {sheet_name!r}")
        seen_names.add(sheet_name)
        src_csv = source_dir / csv_filename
        if not src_csv.is_file():
            raise FileNotFoundError(f"Missing CSV input for xlsx packaging: {src_csv}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.parent / f".tmp_{output_path.name}_{uuid.uuid4().hex[:8]}"

    sheet_counts: dict[str, int] = {}
    sheet_names = [sheet_name for sheet_name, _, _ in sheet_specs]
    try:
        with zipfile.ZipFile(tmp_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            zf.writestr("[Content_Types].xml", _build_content_types_xml(len(sheet_specs)))
            zf.writestr("_rels/.rels", _build_root_rels_xml())
            zf.writestr("xl/workbook.xml", _build_workbook_xml(sheet_names))
            zf.writestr("xl/_rels/workbook.xml.rels", _build_workbook_rels_xml(len(sheet_specs)))
            zf.writestr("xl/styles.xml", _build_styles_xml())

            for idx, (sheet_name, csv_filename, columns) in enumerate(sheet_specs, start=1):
                row_count, actual_header, actual_sha = _stream_csv_to_worksheet(
                    zf,
                    f"xl/worksheets/sheet{idx}.xml",
                    source_dir / csv_filename,
                    columns,
                )
                if expected_manifest_files is not None:
                    if csv_filename not in expected_manifest_files:
                        raise AssertionError(f"{csv_filename} missing from export_manifest.json")
                    meta = expected_manifest_files[csv_filename]
                    if actual_header != meta["columns"]:
                        raise AssertionError(f"Header mismatch on {csv_filename}: {actual_header} != {meta['columns']}")
                    if row_count != int(meta["rows"]):
                        raise AssertionError(
                            f"Row count mismatch on {csv_filename}: actual={row_count}, manifest={meta['rows']}"
                        )
                    if actual_sha != meta["sha256"]:
                        raise AssertionError(
                            f"SHA-256 mismatch for {csv_filename}: actual={actual_sha}, manifest={meta['sha256']}"
                        )
                sheet_counts[sheet_name] = row_count

        sha256_hex = _file_sha256(tmp_path)
        size_bytes = tmp_path.stat().st_size
        os.link(tmp_path, output_path)
        return {
            "filename": output_path.name,
            "total_rows": sum(sheet_counts.values()),
            "sheets": sheet_counts,
            "sha256": sha256_hex,
            "size_bytes": size_bytes,
        }
    finally:
        try:
            tmp_path.unlink()
        except FileNotFoundError:
            pass
        except OSError as cleanup_exc:
            msg = f"Failed to remove temp xlsx file {tmp_path}: {cleanup_exc}"
            print(f"WARNING: {msg}", file=sys.stderr)
            if cleanup_warnings_out is not None:
                cleanup_warnings_out.append(msg)


def package_verified_export_dir(
    export_dir: Path,
    output_path: Path,
    sheet_specs: Sequence[SheetSpec],
    cleanup_warnings_out: list[str] | None = None,
) -> dict[str, Any]:
    """Stream CSVs from a manifest-verified export directory into `.xlsx` with zero reopen races."""
    resolved_dir = export_dir.resolve(strict=True)
    if not resolved_dir.is_dir():
        raise NotADirectoryError(f"Expected export directory at {resolved_dir}")
    if output_path.exists() or output_path.is_symlink():
        raise FileExistsError(f"Refusing to overwrite existing output path: {output_path}")

    manifest_path = resolved_dir / "export_manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Missing export_manifest.json in {resolved_dir}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest_files = manifest.get("files", {})
    for _, csv_filename, _ in sheet_specs:
        if csv_filename not in manifest_files:
            raise AssertionError(f"{csv_filename} missing from export_manifest.json in {resolved_dir}")

    return write_xlsx_bundle(
        resolved_dir,
        output_path,
        sheet_specs,
        expected_manifest_files=manifest_files,
        cleanup_warnings_out=cleanup_warnings_out,
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Package verified mart CSV exports into a schema-typed OOXML .xlsx workbook."
    )
    parser.add_argument(
        "--export-dir",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "data" / "exports" / "latest",
    )
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    from export_marts_for_tableau import ALL_TABLEAU_SHEET_SPECS

    args = _parse_args(argv)
    meta = package_verified_export_dir(
        export_dir=args.export_dir,
        output_path=args.output,
        sheet_specs=ALL_TABLEAU_SHEET_SPECS,
    )
    print(
        f"Packaged {meta['filename']} ({meta['total_rows']:,} rows, "
        f"{meta['size_bytes'] / (1024 * 1024):.2f} MB, sha256={meta['sha256'][:12]}...) -> {args.output}"
    )


if __name__ == "__main__":
    main()
