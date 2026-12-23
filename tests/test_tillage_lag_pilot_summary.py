import csv
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("pilot_summary", Path(__file__).resolve().parents[1] / "scripts/model/summarize_tillage_lag_pilot.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class PilotSummaryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "inputs").mkdir()
        variants = [{"label": label, "source_predictor": predictor} for label, predictor in
                    [("annual", "tillage_prop_01"), *[(f"T{n}", f"tillage_01_prop_T{n}") for n in (1, 3, 5, 8)]]]
        manifest = {"seed": 123, "per_state": 1, "states": ["IA", "IL"], "row_count": 4, "variants": variants}
        (self.root / "inputs/sample_manifest.json").write_text(json.dumps(manifest))
        for variant in variants:
            folder = self.root / "fits" / variant["label"]
            (folder / "run/chkpt").mkdir(parents=True)
            (folder / "output_model").write_text("test fixture")
            summary = {"status": "process complete.", "row_count": 4, "unique_tile_field_count": 2,
                       "model_covars": ["tillage_prop_01", "nccpi3corn", "vpdmax_7", "tillage_prop_01*vpdmax_7", "tillage_prop_01*nccpi3corn", "year_factor"],
                       "scaling": [{"param": "tillage_prop_01", "sd": 0.5}, {"param": "vpdmax_7", "sd": 2}, {"param": "nccpi3corn", "sd": 0.1}]}
            (folder / "fit_summary.json").write_text(json.dumps(summary))
            (folder / "run/chkpt/diagnostics.json").write_text(json.dumps({"rhat_ess_screen_pass": True}))
            with (folder / "run/chkpt/fit_summary.csv").open("w", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(["term", "Estimate", "Est.Error", "Q2.5", "Q97.5"])
                writer.writerows([["tillage_prop_01", 10, 1, 8, 12], ["tillage_prop_01:vpdmax_7", 4, 1, 2, 6],
                                  ["tillage_prop_01:nccpi3corn", 2, 1, 1, 3]])

    def test_exposure_labels_and_unit_conversions(self):
        result = MODULE.summarize(self.root)
        self.assertTrue(result["all_five_passed"])
        with (self.root / "tillage_effects.csv").open(newline="") as handle:
            effects = list(csv.DictReader(handle))
        t8 = [row for row in effects if row["model"] == "T8"]
        self.assertEqual(len(t8), 3)
        self.assertEqual(t8[0]["term"], "tillage_01_prop_T8")
        self.assertEqual(float(t8[0]["estimate_raw_units"]), 20)
        self.assertEqual(float(t8[1]["estimate_raw_units"]), 4)
        self.assertEqual(float(t8[2]["estimate_raw_units"]), 40)

    def test_incomplete_common_cohort_fails_validation(self):
        path = self.root / "fits/T3/fit_summary.json"
        summary = json.loads(path.read_text())
        summary["row_count"] = 3
        path.write_text(json.dumps(summary))
        result = MODULE.summarize(self.root)
        self.assertFalse(result["all_five_passed"])
        self.assertFalse(next(row for row in result["models"] if row["model"] == "T3")["cohort_matches"])


if __name__ == "__main__":
    unittest.main()
