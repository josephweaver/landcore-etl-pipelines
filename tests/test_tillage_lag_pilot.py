import csv
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("pilot", Path(__file__).resolve().parents[1] / "scripts/model/prepare_tillage_lag_pilot.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class LagPilotTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.lags = []
        self.covariates = []
        for fips, state in MODULE.STATES.items():
            for field in range(4):
                for year in range(2013, 2017):
                    key = f"h22v08_{state}_{field}"
                    annual = 0.1 + field / 10
                    self.lags.append({"tile_field_ID": key, "year": year, "tillage_prop_01": annual,
                                      **{f"tillage_01_prop_T{n}": annual * (n + 1) for n in (1, 3, 5, 8)}})
                    self.covariates.append({"tile_field_ID": key, "year": year, "FIPS": fips + "001",
                                            "unscaled_yield": 2100 + field, "nccpi3corn": 0.3 + field / 10,
                                            "vpdmax_7": 19 + (year - 2013), "tillage_prop_01": annual})
        self.lag_file = self.root / "lags.csv"
        self.cov_file = self.root / "cov.csv"
        self.write(self.lag_file, self.lags)
        self.write(self.cov_file, self.covariates)

    @staticmethod
    def write(path, rows):
        with path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

    @staticmethod
    def read(path):
        with path.open(newline="") as handle:
            return list(csv.DictReader(handle))

    def test_balanced_reproducible_common_cohort_and_one_predictor_per_model(self):
        # Even with T8 supplied, a missing shorter lag must exclude the observation.
        self.lags[0]["tillage_01_prop_T1"] = ""
        self.write(self.lag_file, self.lags)
        first = MODULE.prepare(self.lag_file, self.cov_file, self.root / "first", 2, 1234)
        second = MODULE.prepare(self.lag_file, self.cov_file, self.root / "second", 2, 1234)
        self.assertEqual(first["selected_fields_sha256"], second["selected_fields_sha256"])
        self.assertEqual(first["selected_fields_by_state"], {state: 2 for state in MODULE.STATES.values()})
        cohort = self.read(self.root / "first/common_cohort.csv")
        indexed = {(row["tile_field_ID"], row["year"]): row for row in cohort}
        self.assertNotIn((self.lags[0]["tile_field_ID"], "2013"), indexed)
        self.assertEqual(len({row["tile_field_ID"] for row in cohort}), 18)
        for variant in first["variants"]:
            inputs = self.read(self.root / "first" / variant["input_csv"])
            self.assertEqual(len(inputs), len(cohort))
            self.assertEqual(variant["row_key_sha256"], first["row_key_sha256"])
            self.assertFalse(any(name.startswith("tillage_01_prop_T") for name in inputs[0]))
            for row in inputs:
                origin = indexed[(row["tile_field_ID"], row["year"])]
                self.assertAlmostEqual(float(row["tillage_prop_01"]), float(origin[variant["source_predictor"]]))
                for common in ("FIPS", "STATE_CODE", "unscaled_yield", "nccpi3corn", "vpdmax_7"):
                    self.assertEqual(row[common], origin[common])

    def test_no_replacement_or_publishing_when_a_state_has_too_few_fields(self):
        with self.assertRaisesRegex(ValueError, "Insufficient eligible"):
            MODULE.prepare(self.lag_file, self.cov_file, self.root / "short", 5)
        self.assertFalse((self.root / "short/sample_manifest.json").exists())

    def test_duplicate_model_observations_are_rejected(self):
        self.write(self.cov_file, self.covariates + self.covariates[:1])
        with self.assertRaisesRegex(ValueError, "Duplicate model"):
            MODULE.prepare(self.lag_file, self.cov_file, self.root / "duplicate", 2)


if __name__ == "__main__":
    unittest.main()
