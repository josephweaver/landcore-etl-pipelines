#!/usr/bin/env python3
"""Find observed, gap-free high-to-low tillage transitions before yield filtering."""
import argparse
from collections import Counter
import csv
import datetime
import hashlib
from itertools import groupby
import json
import math
from pathlib import Path
import sqlite3
import time

STATES = {"17": "IL", "18": "IN", "19": "IA", "20": "KS", "26": "MI", "27": "MN", "29": "MO", "31": "NE", "38": "ND", "39": "OH", "46": "SD", "55": "WI"}


def number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError):
        return None


def classify(label, prop0, prop1):
    """Use the existing dominant class, independently checking its majority."""
    p0, p1, stored = number(prop0), number(prop1), number(label)
    if p0 is None or p1 is None or not (0 <= p0 <= 1 and 0 <= p1 <= 1) or p0 + p1 <= 0:
        return None, None, None, "invalid_proportions"
    share, coverage = p1 / (p0 + p1), p0 + p1
    if abs(p0 - p1) <= 1e-12:
        return None, share, coverage, "tie"
    if stored not in (0, 1):
        return None, share, coverage, "invalid_stored_label"
    derived = int(p1 > p0)
    if stored != derived:
        return None, share, coverage, "stored_label_majority_mismatch"
    return derived, share, coverage, "ok"


def analyze_history(history, year_min=2005, year_max=2016):
    """Missing years and unknown/tied classes are '?', never high-till zero."""
    years = sorted(history)
    full_pattern = "".join("?" if history.get(y, {}).get("class") is None else str(history[y]["class"]) for y in range(year_min, year_max + 1))
    observed_pattern = full_pattern[years[0] - year_min:years[-1] - year_min + 1]
    clean = "?" not in observed_pattern and "01" in observed_pattern and "10" not in observed_pattern
    pre = observed_pattern.index("1") if clean else 0
    post = len(observed_pattern) - pre if clean else 0
    switch_year = years[0] + pre if clean else None
    windows = [year_min + i for i in range(len(full_pattern) - 7) if full_pattern[i:i + 8] == "00001111"]
    return {"pattern_2005_2016": full_pattern, "observed_pattern": observed_pattern,
            "first_observed_year": years[0], "last_observed_year": years[-1],
            "clean_single_switch": clean, "high_years_before_switch": pre, "low_years_after_switch": post,
            "switch_year": switch_year, "exact_window_start_years": windows}


def export_switchers(source_db, output_dir, min_pre=4, min_post=4, pilot_fields=None):
    started = time.monotonic()
    output_dir.mkdir(parents=True, exist_ok=True)
    if (output_dir / "summary.json").exists() or (output_dir / "switchers.csv").exists():
        raise ValueError("Refusing existing selection outputs; use a fresh directory")
    source_db = source_db.resolve()
    con = sqlite3.connect(source_db.as_uri() + "?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    con.execute("PRAGMA cache_size=-262144")
    con.execute("BEGIN")
    pilot = set()
    if pilot_fields:
        with pilot_fields.open(newline="") as handle:
            pilot = {r["tile_field_ID"] for r in csv.DictReader(handle)}
    counts = Counter({key: 0 for key in ["tillage_rows_scanned", "fields_scanned", "clean_single_switch_any_run_lengths",
        "fields_with_exact_00001111_window", "exact_00001111_windows", "selected_strict_switchers",
        "selected_in_original_900_field_pilot", "selected_with_majority_at_least_80pct_every_observed_year"]})
    row_quality = Counter()
    thresholds = Counter({f"at_least_{n}_high_then_{n}_low": 0 for n in [2, 3, 4, 5]})
    by_state = Counter()
    by_switch_year = Counter()
    eligible_yield = Counter({f"at_least_{n}_complete_outcomes_each_side": 0 for n in [1, 2, 3, 4]})
    examples = []
    field_names = ["tile_field_ID", "FIPS", "state", "switch_year", "first_observed_year", "last_observed_year",
                   "high_years_before_switch", "low_years_after_switch", "pattern_2005_2016", "observed_pattern",
                   "minimum_majority_share", "minimum_classified_share", "pre_yield_observations", "post_yield_observations",
                   "pre_model_complete_observations", "post_model_complete_observations", "in_original_900_field_pilot"]
    long_names = ["tile_field_ID", "FIPS", "state", "year", "event_year", "dominant_tillage", "low_till_share",
                  "classified_share", "classification_status", "unscaled_yield", "vpdmax_7", "nccpi3corn", "model_complete"]
    window_names = ["tile_field_ID", "FIPS", "state", "window_start_year", "switch_year", "window_end_year",
                    "pattern_2005_2016", "clean_single_switch_full_observed_span", "in_original_900_field_pilot"]
    with (output_dir / "switchers.csv").open("w", newline="") as fields_handle, \
         (output_dir / "switcher_field_years.csv").open("w", newline="") as long_handle, \
         (output_dir / "pattern_00001111_windows.csv").open("w", newline="") as windows_handle:
        fields_writer = csv.DictWriter(fields_handle, fieldnames=field_names)
        long_writer = csv.DictWriter(long_handle, fieldnames=long_names)
        windows_writer = csv.DictWriter(windows_handle, fieldnames=window_names)
        for writer in [fields_writer, long_writer, windows_writer]:
            writer.writeheader()
        query = "SELECT tile_field_ID,year,dominant_tillage,tillage_0_prop,tillage_1_prop FROM tillage WHERE year BETWEEN '2005' AND '2016' ORDER BY tile_field_ID,year"
        for field_id, rows in groupby(con.execute(query), key=lambda row: row[0]):
            history = {}
            for _, year, label, prop0, prop1 in rows:
                year = int(year)
                if year in history:
                    raise ValueError(f"Duplicate field-year: {field_id} {year}")
                klass, share, coverage, status = classify(label, prop0, prop1)
                history[year] = {"class": klass, "share": share, "coverage": coverage, "status": status}
                counts["tillage_rows_scanned"] += 1
                row_quality[status] += 1
            counts["fields_scanned"] += 1
            if counts["fields_scanned"] % 100000 == 0:
                print(json.dumps({"fields_scanned": counts["fields_scanned"], "selected": counts["selected_strict_switchers"]}), flush=True)
            analysis = analyze_history(history)
            if analysis["clean_single_switch"]:
                counts["clean_single_switch_any_run_lengths"] += 1
                for threshold in [2, 3, 4, 5]:
                    if min(analysis["high_years_before_switch"], analysis["low_years_after_switch"]) >= threshold:
                        thresholds[f"at_least_{threshold}_high_then_{threshold}_low"] += 1
            selected = analysis["clean_single_switch"] and analysis["high_years_before_switch"] >= min_pre and analysis["low_years_after_switch"] >= min_post
            windows = analysis["exact_window_start_years"]
            if not selected and not windows:
                continue
            geography = con.execute("SELECT FIPS,state FROM fips WHERE tile_field_ID=?", (field_id,)).fetchone()
            fips = str(int(float(geography[0]))).zfill(5) if geography and number(geography[0]) is not None else ""
            state = STATES.get(fips[:2], geography[1] if geography else "")
            in_pilot = field_id in pilot
            if windows:
                counts["fields_with_exact_00001111_window"] += 1
                for start in windows:
                    windows_writer.writerow({"tile_field_ID": field_id, "FIPS": fips, "state": state,
                        "window_start_year": start, "switch_year": start + 4, "window_end_year": start + 7,
                        "pattern_2005_2016": analysis["pattern_2005_2016"],
                        "clean_single_switch_full_observed_span": analysis["clean_single_switch"],
                        "in_original_900_field_pilot": in_pilot})
                    counts["exact_00001111_windows"] += 1
            if not selected:
                continue
            outcome_rows = con.execute("""SELECT c.year,c.unscaled_yield,v.vpdmax_7,n.nccpi3corn
                FROM corn c LEFT JOIN vpd v ON v.tile_field_ID=c.tile_field_ID AND v.year=c.year
                LEFT JOIN nccpi n ON n.tile_field_id=c.tile_field_ID
                WHERE c.tile_field_ID=? AND c.year BETWEEN '2005' AND '2016'""", (field_id,)).fetchall()
            outcomes = {int(r[0]): {"unscaled_yield": number(r[1]), "vpdmax_7": number(r[2]), "nccpi3corn": number(r[3])} for r in outcome_rows}
            record = {name: analysis[name] for name in field_names if name in analysis}
            record.update(tile_field_ID=field_id, FIPS=fips, state=state,
                          minimum_majority_share=min(max(r["share"], 1 - r["share"]) for r in history.values()),
                          minimum_classified_share=min(r["coverage"] for r in history.values()),
                          pre_yield_observations=0, post_yield_observations=0,
                          pre_model_complete_observations=0, post_model_complete_observations=0,
                          in_original_900_field_pilot=in_pilot)
            for year in range(2005, 2017):
                h = history.get(year, {})
                outcome = outcomes.get(year, {})
                complete = all(outcome.get(k) is not None for k in ["unscaled_yield", "vpdmax_7", "nccpi3corn"]) and h.get("class") is not None
                period = "pre" if year < analysis["switch_year"] else "post"
                inside_observed_span = analysis["first_observed_year"] <= year <= analysis["last_observed_year"]
                if inside_observed_span and outcome.get("unscaled_yield") is not None:
                    record[period + "_yield_observations"] += 1
                if inside_observed_span and complete:
                    record[period + "_model_complete_observations"] += 1
                long_writer.writerow({"tile_field_ID": field_id, "FIPS": fips, "state": state, "year": year,
                    "event_year": year - analysis["switch_year"], "dominant_tillage": h.get("class"),
                    "low_till_share": h.get("share"), "classified_share": h.get("coverage"),
                    "classification_status": h.get("status", "missing_calendar_year"), **outcome,
                    "model_complete": complete})
            fields_writer.writerow(record)
            counts["selected_strict_switchers"] += 1
            counts["selected_in_original_900_field_pilot"] += in_pilot
            by_state[state or "unknown"] += 1
            by_switch_year[str(analysis["switch_year"])] += 1
            for threshold in [1, 2, 3, 4]:
                if min(record["pre_model_complete_observations"], record["post_model_complete_observations"]) >= threshold:
                    eligible_yield[f"at_least_{threshold}_complete_outcomes_each_side"] += 1
            if record["minimum_majority_share"] >= .8:
                counts["selected_with_majority_at_least_80pct_every_observed_year"] += 1
            examples.append(record)
            if len(examples) > 100:
                examples.sort(key=example_key)
                del examples[20:]
    examples.sort(key=example_key)
    examples = examples[:20]
    con.close()
    summary = {"source_db": str(source_db), "source_db_bytes": source_db.stat().st_size,
        "source": "Recovered production tillage table, before yield/crop/model joins; not the disconnected D: native export.",
        "year_min": 2005, "year_max": 2016, "minimum_high_years_before": min_pre, "minimum_low_years_after": min_post,
        "tillage_codes": {"0": "high till", "1": "low till"}, "counts": dict(counts), "classification_quality": dict(row_quality),
        "clean_switch_threshold_counts": dict(thresholds), "selected_by_state": dict(sorted(by_state.items())),
        "selected_by_switch_year": dict(sorted(by_switch_year.items())), "yield_coverage": dict(eligible_yield), "examples": examples,
        "selection_notes": [
            "These are tile_field_ID field units, not ownership-level farms.",
            "Primary selection requires one observed 0-to-1 transition, no gaps or uncertain/tied labels between first and last observed years, and no observed reversion.",
            "The observed history is bounded by 2005-2016. Unobserved years outside the observed span do not establish earlier management or later persistence.",
            "Exact eight-year windows are also exported even if the full available field history has gaps or reversions; the clean-history flag distinguishes them.",
            "Selection uses tillage history only. Yield/covariate availability is counted afterward; examples are ranked by coverage and classification margin, never by yield increases.",
            "Majority ties, invalid proportions and disagreements between stored class and majority are unknown; missing years are never filled with 0.",
            "These observational classifications require checking against the original source's crop coverage and classification error before interpreting an adoption event causally.",
        ], "elapsed_seconds": time.monotonic() - started,
        "completed_utc": datetime.datetime.now(datetime.timezone.utc).isoformat()}
    outputs = [output_dir / name for name in ["switchers.csv", "switcher_field_years.csv", "pattern_00001111_windows.csv"]]
    summary["output_sha256"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in outputs}
    (output_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({k: summary[k] for k in ["counts", "clean_switch_threshold_counts", "selected_by_state", "yield_coverage", "elapsed_seconds"]}, indent=2), flush=True)
    return summary


def example_key(row):
    return (-min(row["pre_model_complete_observations"], row["post_model_complete_observations"]),
            -(row["pre_model_complete_observations"] + row["post_model_complete_observations"]),
            -row["minimum_majority_share"], row["tile_field_ID"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-db", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--min-pre", type=int, default=4)
    parser.add_argument("--min-post", type=int, default=4)
    parser.add_argument("--pilot-fields", type=Path)
    args = parser.parse_args()
    if min(args.min_pre, args.min_post) < 1:
        parser.error("Run lengths must be positive")
    export_switchers(args.source_db, args.output_dir, args.min_pre, args.min_post, args.pilot_fields)
