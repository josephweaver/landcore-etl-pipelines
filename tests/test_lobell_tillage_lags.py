import csv
import importlib.util
import json
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/model/build_lobell_tillage_lags.py"
SPEC = importlib.util.spec_from_file_location("tillage_lags", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class TillageLagTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.source = self.folder / "input.csv"
        self.output = self.folder / "lags.csv"
        self.summary = self.folder / "summary.json"

    def write_rows(self, rows):
        with self.source.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

    @staticmethod
    def row(field, year, value):
        return {
            "tile_field_ID": field, "year": year,
            "tillage_0_prop": "" if value is None else 1 - value,
            "tillage_1_prop": "" if value is None else value,
            "source_note": "retained, including commas",
        }

    def read_output(self):
        with self.output.open(newline="", encoding="utf-8") as handle:
            return {(row["tile_field_ID"], int(row["year"])): row for row in csv.DictReader(handle)}

    def test_complete_calendar_windows_across_year_jobs_and_field_boundaries(self):
        rows = [self.row("h12v05_1", year, (year - 2005) / 10) for year in range(2005, 2015)]
        rows += [self.row("h13v05_1", year, 0) for year in range(2005, 2015)]
        rows += [self.row("h12v05_2", year, 1) for year in range(2005, 2015) if year != 2008]
        rows += [self.row("h12v05_3", year, None if year == 2008 else 1) for year in range(2005, 2015)]
        random.Random(19).shuffle(rows)
        self.write_rows(rows)
        original = self.source.read_bytes()
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "--input-csv", str(self.source), "--output-csv", str(self.output),
             "--summary-json", str(self.summary), "--work-dir", str(self.folder / "work")],
            capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        data = self.read_output()
        self.assertEqual(len(data), len(rows))
        self.assertEqual(self.source.read_bytes(), original)
        for lag in (1, 3, 5, 8):
            column = f"tillage_01_prop_T{lag}"
            self.assertEqual(data[("h12v05_1", 2005 + lag - 1)][column], "")
            self.assertAlmostEqual(float(data[("h12v05_1", 2005 + lag)][column]), sum(i / 10 for i in range(lag + 1)))
            self.assertEqual(data[("h13v05_1", 2013)][column], "0")
        self.assertAlmostEqual(float(data[("h12v05_1", 2011)]["tillage_01_prop_T1"]), 1.1)
        self.assertAlmostEqual(float(data[("h12v05_1", 2013)]["tillage_01_prop_T8"]), 3.6)
        for field in ("h12v05_2", "h12v05_3"):
            self.assertEqual(data[(field, 2013)]["tillage_01_prop_T8"], "")
            self.assertEqual(data[(field, 2009)]["tillage_01_prop_T1"], "")
            self.assertEqual(data[(field, 2010)]["tillage_01_prop_T1"], "2")
            self.assertEqual(data[(field, 2014)]["tillage_01_prop_T5"], "6")
        self.assertEqual(data[("h12v05_1", 2013)]["source_note"], "retained, including commas")
        summary = json.loads(self.summary.read_text())
        self.assertEqual(summary["row_count"], len(rows))
        self.assertEqual(summary["missing_annual_share_rows"], 1)
        self.assertEqual(summary["lag_windows"]["tillage_01_prop_T8"]["required_year_count"], 9)
        self.assertEqual(summary["missing_lag_rows"]["tillage_01_prop_T8"], 35)

    def test_invalid_or_missing_proportions_do_not_become_zero(self):
        for prop_0, prop_1 in [("", "0.5"), ("0.5", ""), ("0", "0"), ("nan", "0.5"),
                               ("0.5", "inf"), ("NA", "1"), ("-1", "0"), ("0", "2")]:
            with self.subTest(prop_0=prop_0, prop_1=prop_1):
                self.assertIsNone(MODULE._annual_share({"tillage_0_prop": prop_0, "tillage_1_prop": prop_1}))
        self.assertEqual(MODULE._annual_share({"tillage_0_prop": "0.2", "tillage_1_prop": "0.3"}), 0.6)

    def test_duplicate_calendar_keys_fail_before_output_is_written(self):
        self.write_rows([self.row("h12v05_1", "2005", 1), self.row("h12v05_1", "02005", 0)])
        self.output.write_text("existing output\n")
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            MODULE.build(self.source, self.output, self.summary)
        self.assertEqual(self.output.read_text(), "existing output\n")

    def test_multiple_import_batches_and_repeated_postprocessing(self):
        rows = [self.row(f"h12v05_{field}", year, 1) for field in range(840) for year in range(2005, 2017)]
        self.write_rows(rows)
        summary = MODULE.build(self.source, self.output, self.summary)
        self.assertEqual(summary["row_count"], 10080)
        self.assertEqual(summary["field_count"], 840)
        self.assertEqual(self.read_output()[("h12v05_839", 2016)]["tillage_01_prop_T8"], "9")
        second = self.folder / "second.csv"
        MODULE.build(self.output, second, self.folder / "second.json")
        self.assertEqual(self.output.read_bytes(), second.read_bytes())


if __name__ == "__main__":
    unittest.main()
