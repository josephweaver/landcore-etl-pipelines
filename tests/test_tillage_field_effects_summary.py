import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest


SPEC = importlib.util.spec_from_file_location("field_effect_summary", Path(__file__).resolve().parents[1] / "scripts/model/summarize_tillage_field_effects.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def write_csv(path, rows):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


class FieldEffectSummaryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "baseline").mkdir()
        predictors = {label: label + "_source" for label in ["annual", "T1", "T3", "T5", "T8"]}
        tasks = [{"label": label, "specification": spec} for label in predictors for spec in ["within_between", "field_fixed"]]
        (self.root / "comparison_manifest.json").write_text(json.dumps({"predictors": predictors, "tasks": tasks, "row_count": 4, "field_count": 2}))
        (self.root / "baseline/results.json").write_text(json.dumps({"models": [{"model": label, "passed": True} for label in predictors]}))
        write_csv(self.root / "baseline/tillage_effects.csv", [{"model": label, "source_predictor": predictor, "term": predictor,
                  "estimate_standardized": -1, "lower_95_standardized": -2, "upper_95_standardized": 0,
                  "estimate_raw_units": -2, "lower_95_raw_units": -4, "upper_95_raw_units": 0} for label, predictor in predictors.items()])
        for task in tasks:
            folder = self.root / "fits" / task["specification"] / task["label"]
            folder.mkdir(parents=True)
            (folder / "status.json").write_text(json.dumps({"status": "process complete."}))
            (folder / "fit_summary.json").write_text(json.dumps({"passed": True, "row_count": 4, "field_count": 2, "diagnostics": {}}))
            write_csv(folder / "scaling.csv", [{"term": term, "sd": sd} for term, sd in [("exposure", .5), ("vpd", 2), ("nccpi", .1)]])
            terms = ["within_exposure", "between_exposure", "within_exposure_vpd", "between_exposure_nccpi"] if task["specification"] == "within_between" else ["exposure", "exposure_vpd", "exposure_nccpi"]
            write_csv(folder / "coefficients.csv", [{"term": term, "Estimate": index + 1, "Q2.5": index, "Q97.5": index + 2} for index, term in enumerate(terms)])

    def test_components_and_raw_units_remain_distinct(self):
        result = MODULE.summarize(self.root)
        self.assertTrue(result["all_ten_passed"])
        self.assertEqual(len(result["main_effects"]), 20)
        annual = [row for row in result["main_effects"] if row["label"] == "annual"]
        self.assertEqual([row["estimate_raw_units"] for row in annual], [-2, 2, 4, 2])
        with (self.root / "tillage_effects.csv").open(newline="") as handle:
            effects = list(csv.DictReader(handle))
        interaction = next(row for row in effects if row["label"] == "annual" and row["specification"] == "within_between" and row["component"] == "between" and row["term"] == "exposure_nccpi")
        self.assertEqual(float(interaction["estimate_raw_units"]), 80)

    def test_cohort_mismatch_and_failed_status_cannot_pass(self):
        folder = self.root / "fits/field_fixed/T8"
        summary = json.loads((folder / "fit_summary.json").read_text())
        summary["row_count"] = 3
        (folder / "fit_summary.json").write_text(json.dumps(summary))
        (self.root / "fits/within_between/annual/status.json").write_text(json.dumps({"status": "failed", "error": "fixture failure"}))
        result = MODULE.summarize(self.root)
        self.assertFalse(result["all_ten_passed"])
        self.assertEqual(sum(not row["passed"] for row in result["models"]), 2)


if __name__ == "__main__":
    unittest.main()
