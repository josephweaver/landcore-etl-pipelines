import importlib.util
import contextlib
import csv
import io
from pathlib import Path
import sqlite3
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("switchers", Path(__file__).resolve().parents[1] / "scripts/model/find_tillage_switchers.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def history(pattern, first=2005):
    return {first + i: {"class": None if value == "?" else int(value)} for i, value in enumerate(pattern)}


class SwitcherTests(unittest.TestCase):
    def test_exact_and_longer_single_switch(self):
        result = MODULE.analyze_history(history("000001111111"))
        self.assertTrue(result["clean_single_switch"])
        self.assertEqual(result["switch_year"], 2010)
        self.assertEqual(result["high_years_before_switch"], 5)
        self.assertEqual(result["low_years_after_switch"], 7)
        self.assertEqual(result["exact_window_start_years"], [2006])

    def test_local_window_is_not_necessarily_a_clean_full_history(self):
        result = MODULE.analyze_history(history("000011110000"))
        self.assertFalse(result["clean_single_switch"])
        self.assertEqual(result["exact_window_start_years"], [2005])

    def test_missing_calendar_year_and_tie_are_not_high_till(self):
        rows = history("00001111")
        del rows[2007]
        self.assertFalse(MODULE.analyze_history(rows)["clean_single_switch"])
        self.assertEqual(MODULE.analyze_history(rows)["exact_window_start_years"], [])
        self.assertIsNone(MODULE.classify("0", ".5", ".5")[0])
        self.assertIsNone(MODULE.classify("0", "0", "0")[0])

    def test_observed_span_and_no_invented_adoption(self):
        result = MODULE.analyze_history(history("00001111", first=2009))
        self.assertTrue(result["clean_single_switch"])
        self.assertEqual(result["pattern_2005_2016"], "????00001111")
        self.assertEqual(result["switch_year"], 2013)
        self.assertFalse(MODULE.analyze_history(history("11111111"))["clean_single_switch"])
        self.assertFalse(MODULE.analyze_history(history("11110000"))["clean_single_switch"])

    def test_stored_class_must_match_majority(self):
        self.assertEqual(MODULE.classify("1", ".1", ".8")[0], 1)
        self.assertEqual(MODULE.classify("0", ".8", ".1")[0], 0)
        self.assertEqual(MODULE.classify("1", ".8", ".1")[3], "stored_label_majority_mismatch")

    def test_export_selection_does_not_require_positive_yields_or_available_outcomes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source.sqlite3"
            con = sqlite3.connect(source)
            con.executescript("""
                CREATE TABLE tillage(tile_field_ID TEXT,year TEXT,dominant_tillage TEXT,tillage_0_prop TEXT,tillage_1_prop TEXT,PRIMARY KEY(tile_field_ID,year));
                CREATE TABLE fips(tile_field_ID TEXT PRIMARY KEY,FIPS TEXT,state TEXT);
                CREATE TABLE corn(tile_field_ID TEXT,year TEXT,unscaled_yield TEXT,PRIMARY KEY(tile_field_ID,year));
                CREATE TABLE vpd(tile_field_ID TEXT,year TEXT,vpdmax_7 TEXT,PRIMARY KEY(tile_field_ID,year));
                CREATE TABLE nccpi(tile_field_id TEXT PRIMARY KEY,nccpi3corn TEXT);
            """)
            for field, pattern in [("a", "00001111"), ("b", "00001111"), ("c", "000011110000")]:
                con.execute("INSERT INTO fips VALUES(?,?,?)", (field, "19001", ""))
                con.execute("INSERT INTO nccpi VALUES(?,?)", (field, ".6"))
                for i, klass in enumerate(pattern):
                    year = str(2005 + i)
                    con.execute("INSERT INTO tillage VALUES(?,?,?,?,?)", (field, year, klass, ".9" if klass == "0" else ".1", ".9" if klass == "1" else ".1"))
                    if field == "a":
                        con.execute("INSERT INTO corn VALUES(?,?,?)", (field, year, str(2500 - i * 100)))
                        con.execute("INSERT INTO vpd VALUES(?,?,?)", (field, year, "18"))
            con.commit()
            con.close()
            with contextlib.redirect_stdout(io.StringIO()):
                result = MODULE.export_switchers(source, root / "out")
            self.assertEqual(result["counts"]["selected_strict_switchers"], 2)
            self.assertEqual(result["counts"]["fields_with_exact_00001111_window"], 3)
            self.assertEqual(result["yield_coverage"]["at_least_4_complete_outcomes_each_side"], 1)
            with (root / "out/switchers.csv").open(newline="") as handle:
                selected = list(csv.DictReader(handle))
            self.assertEqual({r["tile_field_ID"] for r in selected}, {"a", "b"})
            self.assertEqual(result["examples"][0]["tile_field_ID"], "a")


if __name__ == "__main__":
    unittest.main()
