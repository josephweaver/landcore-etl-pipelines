#!/usr/bin/env python3
"""Collect the separate lag fits and label their existing fitter's exposure slot."""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def summarize(root: Path) -> dict:
    manifest = json.loads((root / "inputs/sample_manifest.json").read_text())
    model_rows, coefficient_rows = [], []
    expected_terms = {"tillage_prop_01", "nccpi3corn", "vpdmax_7", "tillage_prop_01*vpdmax_7", "tillage_prop_01*nccpi3corn", "year_factor"}
    for variant in manifest["variants"]:
        label = variant["label"]
        fit_dir = root / "fits" / label
        summary_path = fit_dir / "fit_summary.json"
        diagnostics_path = fit_dir / "run/chkpt/diagnostics.json"
        summary = json.loads(summary_path.read_text()) if summary_path.exists() else {}
        diagnostics = json.loads(diagnostics_path.read_text()) if diagnostics_path.exists() else {}
        cohort_matches = (summary.get("row_count") == manifest["row_count"] and
                          summary.get("unique_tile_field_count") == manifest["per_state"] * len(manifest["states"]))
        formula_matches = set(summary.get("model_covars", [])) == expected_terms
        complete = summary.get("status") == "process complete." and (fit_dir / "output_model").is_file()
        passed = complete and cohort_matches and formula_matches and diagnostics.get("rhat_ess_screen_pass", False)
        model_rows.append({
            "model": label, "source_predictor": variant["source_predictor"],
            "status": summary.get("status", "no fit summary"), "passed": bool(passed),
            "row_count": summary.get("row_count"), "field_count": summary.get("unique_tile_field_count"),
            "cohort_matches": cohort_matches, "single_exposure_formula_matches": formula_matches,
            "max_rhat": diagnostics.get("max_rhat"), "min_bulk_ess": diagnostics.get("min_bulk_ess"),
            "min_tail_ess": diagnostics.get("min_tail_ess"), "divergences": diagnostics.get("num_divergent"),
            "treedepth_hits": diagnostics.get("num_max_treedepth"), "min_ebfmi": diagnostics.get("min_ebfmi"),
            "prediction_export_max_error": diagnostics.get("original_scale_prediction_max_error"),
        })
        fixed_path = fit_dir / "run/chkpt/fit_summary.csv"
        if not fixed_path.exists():
            continue
        with fixed_path.open(newline="", encoding="utf-8") as handle:
            fixed = list(csv.DictReader(handle))
        scales = {row["param"]: row["sd"] for row in summary["scaling"]}
        for row in fixed:
            term = row["term"]
            if term == "tillage_prop_01":
                divisor = scales["tillage_prop_01"]
            elif term in {"tillage_prop_01:vpdmax_7", "vpdmax_7:tillage_prop_01"}:
                divisor = scales["tillage_prop_01"] * scales["vpdmax_7"]
            elif term in {"tillage_prop_01:nccpi3corn", "nccpi3corn:tillage_prop_01"}:
                divisor = scales["tillage_prop_01"] * scales["nccpi3corn"]
            else:
                divisor = None
            estimate = float(row["Estimate"])
            lo = float(row.get("Q2.5", row.get("l-95% CI", "nan")))
            hi = float(row.get("Q97.5", row.get("u-95% CI", "nan")))
            coefficient_rows.append({
                "model": label, "source_predictor": variant["source_predictor"],
                "term": term.replace("tillage_prop_01", variant["source_predictor"]),
                "estimate_standardized": estimate, "sd_standardized": float(row["Est.Error"]),
                "lower_95_standardized": lo, "upper_95_standardized": hi,
                "estimate_raw_units": estimate / divisor if divisor else "",
                "lower_95_raw_units": lo / divisor if divisor else "",
                "upper_95_raw_units": hi / divisor if divisor else "",
                "diagnostics_passed": bool(passed),
            })
    result = {
        "all_five_passed": len(model_rows) == 5 and all(row["passed"] for row in model_rows),
        "sample_seed": manifest["seed"], "fields_per_state": manifest["per_state"],
        "states": manifest["states"], "row_count": manifest["row_count"],
        "models": model_rows,
        "notes": [
            "Five separate models; every model has one exposure and its VPD/NCCPI interactions.",
            "All models share the same field-year cohort, year reference and Gaussian field-intercept model.",
            "Standardized coefficients use each model's exposure SD and the common VPD/NCCPI SDs.",
            "The main tillage coefficient is conditional on mean July VPD and mean NCCPI; interactions modify that association.",
            "Raw-unit main effects are per one unit of the selected annual share or inclusive sum at those covariate means.",
            "Convergence checks do not establish predictive superiority or causal interpretation.",
        ],
    }
    write_csv(root / "models.csv", model_rows)
    write_csv(root / "fixed_effects.csv", coefficient_rows)
    write_csv(root / "tillage_effects.csv", [row for row in coefficient_rows if row["source_predictor"] in row["term"]])
    (root / "results.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    result = summarize(args.root)
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["all_five_passed"] else 1)
