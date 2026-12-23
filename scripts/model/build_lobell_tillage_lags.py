#!/usr/bin/env python3
"""Post-process normalized Lobell field-year rows into complete tillage windows."""
from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import sqlite3
import tempfile
from pathlib import Path


LOG = logging.getLogger(__name__)
LAGS = (1, 3, 5, 8)
LAG_COLUMNS = tuple(f"tillage_01_prop_T{lag}" for lag in LAGS)
BATCH_SIZE = 10000


def _proportion(value: str) -> float | None:
    try:
        number = float(value)
    except (ValueError, TypeError):
        return None
    return number if math.isfinite(number) and 0 <= number <= 1 else None


def _annual_share(row: dict[str, str]) -> float | None:
    prop_0 = _proportion(row["tillage_0_prop"])
    prop_1 = _proportion(row["tillage_1_prop"])
    if prop_0 is None or prop_1 is None or prop_0 + prop_1 <= 0:
        return None
    # Match the existing model-input column's 12-significant-digit precision.
    return float(f"{prop_1 / (prop_0 + prop_1):.12g}")


def build(input_csv: Path, output_csv: Path, summary_json: Path, work_dir: Path | None = None) -> dict:
    input_csv, output_csv, summary_json = (p.resolve() for p in (input_csv, output_csv, summary_json))
    if len({input_csv, output_csv, summary_json}) != 3:
        raise ValueError("Input, output, and summary paths must be different.")
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    summary_json.parent.mkdir(parents=True, exist_ok=True)
    if work_dir is not None:
        work_dir.mkdir(parents=True, exist_ok=True)

    row_count = 0
    year_counts: dict[int, int] = {}
    missing_annual = 0
    missing_lags = {column: 0 for column in LAG_COLUMNS}
    field_count = 0
    with tempfile.TemporaryDirectory(prefix="tillage_lags_", dir=work_dir or output_csv.parent) as temp_dir:
        conn = sqlite3.connect(str(Path(temp_dir) / "history.sqlite3"))
        try:
            conn.execute("PRAGMA journal_mode = OFF")
            conn.execute("PRAGMA temp_store = FILE")
            conn.execute("PRAGMA cache_size = -32000")
            conn.execute(
                "CREATE TABLE history (tile_field_ID TEXT, year INTEGER, payload TEXT, share REAL)"
            )
            LOG.info("Reading normalized tillage field-year data: %s", input_csv)
            with input_csv.open(encoding="utf-8-sig", newline="") as src:
                reader = csv.DictReader(src)
                fieldnames = reader.fieldnames or []
                required = {"tile_field_ID", "year", "tillage_0_prop", "tillage_1_prop"}
                if not required.issubset(fieldnames):
                    raise ValueError(f"Missing input columns: {sorted(required - set(fieldnames))}")
                output_fields = fieldnames + [
                    column for column in ("tillage_prop_01", *LAG_COLUMNS) if column not in fieldnames
                ]
                batch = []
                for row in reader:
                    if None in row or any(value is None for value in row.values()):
                        raise ValueError(f"Malformed CSV row at line {reader.line_num}")
                    field = row["tile_field_ID"].strip()
                    if not field:
                        raise ValueError(f"Missing tile_field_ID at line {reader.line_num}")
                    try:
                        year = int(row["year"])
                    except ValueError as exc:
                        raise ValueError(f"Invalid year at line {reader.line_num}: {row['year']!r}") from exc
                    share = _annual_share(row)
                    missing_annual += share is None
                    batch.append((field, year, json.dumps(row, separators=(",", ":")), share))
                    row_count += 1
                    year_counts[year] = year_counts.get(year, 0) + 1
                    if len(batch) >= BATCH_SIZE:
                        conn.executemany("INSERT INTO history VALUES (?, ?, ?, ?)", batch)
                        batch.clear()
                        if row_count % 100000 == 0:
                            LOG.info("Imported %s tillage field-year rows", row_count)
                conn.executemany("INSERT INTO history VALUES (?, ?, ?, ?)", batch)
                conn.commit()

            # Bulk-build the key index after loading year-partitioned source rows.
            LOG.info("Checking unique field-year keys and ordering %s rows", row_count)
            conn.execute("CREATE UNIQUE INDEX history_key ON history(tile_field_ID, year)")
            conn.commit()

            LOG.info("Writing inclusive tillage lag sums: %s", output_csv)
            with output_csv.open("w", encoding="utf-8", newline="") as dst:
                writer = csv.DictWriter(dst, fieldnames=output_fields)
                writer.writeheader()
                current_field = None
                history: dict[int, float | None] = {}
                for field, year, payload, share in conn.execute(
                    "SELECT tile_field_ID, year, payload, share FROM history ORDER BY tile_field_ID, year"
                ):
                    if field != current_field:
                        current_field = field
                        history.clear()
                        field_count += 1
                    history[year] = share
                    for old_year in list(history):
                        if old_year < year - max(LAGS):
                            del history[old_year]
                    row = json.loads(payload)
                    row["tillage_prop_01"] = "" if share is None else f"{share:.12g}"
                    for lag, column in zip(LAGS, LAG_COLUMNS):
                        values = [history.get(t) for t in range(year - lag, year + 1)]
                        if any(value is None for value in values):
                            row[column] = ""
                            missing_lags[column] += 1
                        else:
                            row[column] = f"{math.fsum(values):.12g}"
                    writer.writerow(row)
        except sqlite3.IntegrityError as exc:
            raise ValueError("Duplicate (tile_field_ID, year) in tillage input.") from exc
        finally:
            conn.close()

    summary = {
        "input_csv": input_csv.as_posix(),
        "output_csv": output_csv.as_posix(),
        "row_count": row_count,
        "field_count": field_count,
        "year_min": min(year_counts) if year_counts else None,
        "year_max": max(year_counts) if year_counts else None,
        "rows_by_year": dict(sorted(year_counts.items())),
        "annual_share": "tillage_prop_01 = tillage_1_prop / (tillage_0_prop + tillage_1_prop)",
        "missing_annual_share_rows": missing_annual,
        "lag_missing_policy": "require_all_calendar_years_and_valid_annual_shares",
        "lag_windows": {
            column: {"start_offset": -lag, "end_offset": 0, "required_year_count": lag + 1}
            for lag, column in zip(LAGS, LAG_COLUMNS)
        },
        "missing_lag_rows": missing_lags,
    }
    LOG.info("Writing tillage lag summary: %s", summary_json)
    summary_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-csv", required=True)
    parser.add_argument("--output-csv", required=True)
    parser.add_argument("--summary-json", required=True)
    parser.add_argument("--work-dir")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        summary = build(
            Path(args.input_csv).expanduser(), Path(args.output_csv).expanduser(),
            Path(args.summary_json).expanduser(), Path(args.work_dir).expanduser() if args.work_dir else None,
        )
    except Exception:
        LOG.exception("Tillage lag post-processing failed")
        return 1
    if args.verbose:
        print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
