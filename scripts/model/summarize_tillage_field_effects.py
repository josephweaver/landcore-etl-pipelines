#!/usr/bin/env python3
"""Compare matched-cohort random, within/between, and field fixed effects."""
import argparse
import csv
import json
from pathlib import Path


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_csv(path, rows):
    if rows:
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def summarize(root):
    manifest = json.loads((root / "comparison_manifest.json").read_text())
    models, effects = [], []
    baseline_results = json.loads((root / "baseline/results.json").read_text())
    baseline_passed = {r["model"]: r["passed"] for r in baseline_results["models"]}
    for row in read_csv(root / "baseline/tillage_effects.csv"):
        if row["term"] != row["source_predictor"]:
            continue
        effects.append({"label": row["model"], "specification": "original_random_intercept", "component": "combined",
                        "source_predictor": row["source_predictor"], "term": "exposure",
                        "estimate_standardized": float(row["estimate_standardized"]),
                        "lower_95_standardized": float(row["lower_95_standardized"]),
                        "upper_95_standardized": float(row["upper_95_standardized"]),
                        "estimate_raw_units": float(row["estimate_raw_units"]),
                        "lower_95_raw_units": float(row["lower_95_raw_units"]),
                        "upper_95_raw_units": float(row["upper_95_raw_units"]),
                        "diagnostics_passed": baseline_passed[row["model"]]})
    for task in manifest["tasks"]:
        folder = root / "fits" / task["specification"] / task["label"]
        summary = json.loads((folder / "fit_summary.json").read_text()) if (folder / "fit_summary.json").exists() else {}
        status = json.loads((folder / "status.json").read_text()) if (folder / "status.json").exists() else {}
        diagnostics = summary.get("diagnostics", {})
        cohort_matches = summary.get("row_count") == manifest["row_count"] and summary.get("field_count") == manifest["field_count"]
        passed = summary.get("passed", False) and cohort_matches and status.get("status") == "process complete."
        models.append({**task, "status": status.get("status", "not started"), "passed": bool(passed),
                       "cohort_matches": cohort_matches, "error": status.get("error", ""),
                       **{k: diagnostics.get(k) for k in ["max_rhat", "min_bulk_ess", "min_tail_ess", "num_divergent", "num_max_treedepth", "min_ebfmi"]}})
        if not summary or not (folder / "coefficients.csv").exists():
            continue
        scales = {r["term"]: float(r["sd"]) for r in read_csv(folder / "scaling.csv")}
        for row in read_csv(folder / "coefficients.csv"):
            term = row["term"]
            base = term.removeprefix("within_").removeprefix("between_")
            if not base.startswith("exposure"):
                continue
            component = "between" if term.startswith("between_") else "within"
            divisor = scales["exposure"]
            if base == "exposure_vpd":
                divisor *= scales["vpd"]
            elif base == "exposure_nccpi":
                divisor *= scales["nccpi"]
            estimate, lower, upper = (float(row[k]) for k in ["Estimate", "Q2.5", "Q97.5"])
            effects.append({"label": task["label"], "specification": task["specification"], "component": component,
                            "source_predictor": manifest["predictors"][task["label"]], "term": base,
                            "estimate_standardized": estimate, "lower_95_standardized": lower, "upper_95_standardized": upper,
                            "estimate_raw_units": estimate / divisor, "lower_95_raw_units": lower / divisor,
                            "upper_95_raw_units": upper / divisor, "diagnostics_passed": bool(passed)})
    main_effects = [r for r in effects if r["term"] == "exposure"]
    result = {"all_ten_passed": len(models) == 10 and all(r["passed"] for r in models),
              "row_count": manifest["row_count"], "field_count": manifest["field_count"],
              "models": models, "main_effects": main_effects,
              "notes": [
                  "Exposure remains the original continuous annual share or inclusive history sum; 1 denotes low till and 0 high till.",
                  "All ten new fits use the unchanged 900-field, 2798-row pilot cohort.",
                  "Within/between decomposition applies to full original design columns, including both interaction products and year indicators.",
                  "Field fixed effects use exact orthonormal contrasts with N-G observations; the field-constant NCCPI main effect is absorbed.",
                  "Original exposure/VPD slope-prior rules and original-response sigma prior are preserved; flat field intercepts replace the original intercept and field-SD priors in field-fixed models.",
                  "Main coefficients are on the original globally standardized exposure scale, conditional on globally mean VPD and NCCPI; this is not a new within-component SD.",
                  "Credible intervals do not establish causality. These models do not estimate years since adoption.",
              ]}
    write_csv(root / "models.csv", models)
    write_csv(root / "tillage_effects.csv", effects)
    write_csv(root / "main_effects.csv", main_effects)
    (root / "results.json").write_text(json.dumps(result, indent=2) + "\n")
    lines = ["# Matched-cohort field-effect comparison", "", "All estimates below are per original exposure SD, at mean VPD and NCCPI.", "",
             "| Exposure | Original random intercept | Within/between: within | Within/between: between | Field fixed effects |",
             "| --- | --- | --- | --- | --- |"]
    for label in manifest["predictors"]:
        cells = []
        for spec, component in [("original_random_intercept", "combined"), ("within_between", "within"), ("within_between", "between"), ("field_fixed", "within")]:
            row = next((r for r in main_effects if r["label"] == label and r["specification"] == spec and r["component"] == component), None)
            cells.append(f'{row["estimate_standardized"]:.2f} [{row["lower_95_standardized"]:.2f}, {row["upper_95_standardized"]:.2f}]' + (" (diagnostics failed)" if not row["diagnostics_passed"] else "") if row else "pending")
        lines.append("| " + " | ".join([label, *cells]) + " |")
    lines += ["", *["- " + note for note in result["notes"]], ""]
    (root / "comparison.md").write_text("\n".join(lines))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    result = summarize(args.root)
    print(json.dumps({"all_ten_passed": result["all_ten_passed"], "models": result["models"]}, indent=2))
    raise SystemExit(0 if result["all_ten_passed"] else 1)
