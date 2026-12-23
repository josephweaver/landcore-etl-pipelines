#!/usr/bin/env python3
"""Add explicit classification-coverage diagnostics to the switcher inventory."""
import argparse
import csv
import json
from pathlib import Path


def write_csv(path, rows, names):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=names)
        writer.writeheader()
        writer.writerows(rows)


def complete_each_side(row, n=4):
    return min(int(row["pre_model_complete_observations"]), int(row["post_model_complete_observations"])) >= n


def summarize(root):
    summary = json.loads((root / "summary.json").read_text())
    with (root / "switchers.csv").open(newline="") as handle:
        reader = csv.DictReader(handle)
        names = reader.fieldnames
        rows = list(reader)
    assert len(rows) == summary["counts"]["selected_strict_switchers"]
    coverage, majority = {}, {}
    for threshold in [0, .1, .25, .5, .8]:
        selected = [r for r in rows if float(r["minimum_classified_share"]) >= threshold]
        coverage[str(threshold)] = {"fields": len(selected), "with_4_complete_outcomes_each_side": sum(complete_each_side(r) for r in selected)}
    for threshold in [.5, .6, .7, .8, .9]:
        selected = [r for r in rows if float(r["minimum_majority_share"]) >= threshold]
        majority[str(threshold)] = {"fields": len(selected), "with_4_complete_outcomes_each_side": sum(complete_each_side(r) for r in selected)}
    model_ready = [r for r in rows if complete_each_side(r)]
    examples = sorted(model_ready, key=lambda r: (-float(r["minimum_classified_share"]), -float(r["minimum_majority_share"]), r["tile_field_ID"]))[:20]
    write_csv(root / "four_outcomes_each_side.csv", model_ready, names)
    write_csv(root / "examples_by_classified_coverage.csv", examples, names)
    diagnostics = {"coverage_threshold_applies_to": "Minimum tillage_0_prop + tillage_1_prop over all observed years",
        "majority_threshold_applies_to": "Minimum max(low_till_share,1-low_till_share) among classified pixels over all observed years",
        "coverage_thresholds": coverage, "majority_thresholds": majority,
        "example_rule": "At least four model-complete outcomes each side, then descending minimum classified share and majority share; no selection on yield changes.",
        "interpretation": "Classified transition candidates, not independently verified farm-management adoption events."}
    (root / "quality_summary.json").write_text(json.dumps(diagnostics, indent=2) + "\n")
    counts = summary["counts"]
    lines = ["# High-to-low tillage transition candidates", "",
        f"Scanned {counts['tillage_rows_scanned']:,} field-years from {counts['fields_scanned']:,} mapped fields, 2005-2016.", "",
        f"Found **{counts['selected_strict_switchers']:,}** clean single-switch histories with at least four consecutive high-till years (0), then at least four consecutive low-till years (1), no internal missing years or uncertain labels, and no observed reversion.", "",
        f"**{len(model_ready):,}** have at least four usable yield, VPD and NCCPI observations on each side. **{counts['selected_in_original_900_field_pilot']}** of the strict switchers were in the earlier 900-field pilot.", "",
        f"The less restrictive eight-year-window search found **{counts['fields_with_exact_00001111_window']:,}** fields containing `00001111`; some have gaps or reversions elsewhere in their available history.", "",
        "## History-length sensitivity", "", "| Minimum high years then low years | Clean fields |", "| --- | ---: |"]
    for n in [2, 3, 4, 5]:
        lines.append(f"| {n} then {n} | {summary['clean_switch_threshold_counts'][f'at_least_{n}_high_then_{n}_low']:,} |")
    lines += ["", "## Classification coverage", "",
        "Dominant class is determined among classified pixels. Sparse classified coverage can make a sequence unrepresentative of whole-field management.", "",
        "| Minimum classified fraction in every observed year | All strict candidates | With four complete outcomes each side |", "| --- | ---: | ---: |"]
    for threshold, item in coverage.items():
        lines.append(f"| {float(threshold):.0%} | {item['fields']:,} | {item['with_4_complete_outcomes_each_side']:,} |")
    lines += ["", "These are observed classification patterns. They need coverage and crop-history validation before being interpreted as management adoption.", "",
        "## Examples", "", "Examples prioritize classified coverage among fields with four complete outcomes on each side. They were not selected for a yield increase.", "",
        "| Field ID | State | Observed years | High then low years | First low year | Minimum classified fraction |", "| --- | --- | --- | --- | ---: | ---: |"]
    for row in examples[:10]:
        lines.append(f"| {row['tile_field_ID']} | {row['state']} | {row['first_observed_year']}-{row['last_observed_year']} | {row['high_years_before_switch']} then {row['low_years_after_switch']} | {row['switch_year']} | {float(row['minimum_classified_share']):.1%} |")
    lines += ["", "## Files", "",
        "- `switchers.csv`: all strict transition candidates, including patterns, FIPS, classification measures and outcome counts.",
        "- `four_outcomes_each_side.csv`: the outcome-availability subset, without any requirement on yield direction.",
        "- `switcher_field_years.csv`: annual tillage, yield and covariate records, with event year relative to first observed low till.",
        "- `pattern_00001111_windows.csv`: exact eight-year-window matches, with a full-history clean-switch flag.",
        "- `examples_by_classified_coverage.csv`: twenty illustrative candidates ranked by coverage.",
        "- `summary.json` and `quality_summary.json`: counts, provenance and quality diagnostics.", "",
        "## Scope", "", *["- " + note for note in summary["selection_notes"]], "",
        f"Source: `{summary['source_db']}`. This is the recovered production tillage table; the disconnected D: native export was not opened or altered.", ""]
    (root / "README.md").write_text("\n".join(lines), encoding="utf-8")
    print(json.dumps({"strict_candidates": len(rows), "four_outcomes_each_side": len(model_ready), "coverage_thresholds": coverage}, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    summarize(args.root)
