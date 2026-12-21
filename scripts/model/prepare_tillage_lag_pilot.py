#!/usr/bin/env python3
"""Sample a common nine-state cohort and prepare separate existing-model inputs."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
from pathlib import Path

import duckdb


STATES = {"17": "IL", "18": "IN", "19": "IA", "26": "MI", "27": "MN", "29": "MO", "39": "OH", "46": "SD", "55": "WI"}
PREDICTORS = {"annual": "tillage_prop_01", **{f"T{n}": f"tillage_01_prop_T{n}" for n in (1, 3, 5, 8)}}
LOG = logging.getLogger(__name__)


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def prepare(lag_csv: Path, covariates_csv: Path, output_dir: Path, per_state: int = 100,
            seed: int = 20261023, min_observations: int = 2) -> dict:
    if per_state < 1 or min_observations < 2:
        raise ValueError("Require positive per-state sample size and at least two usable observations per field.")
    output_dir.mkdir(parents=True, exist_ok=True)
    if (output_dir / "sample_manifest.json").exists():
        raise ValueError("Sample manifest already exists; use a new output directory.")
    connection = duckdb.connect()
    connection.execute("SET threads=4")
    connection.execute("SET memory_limit='2GB'")
    connection.execute("SET temp_directory = ?", [str((output_dir / "work").resolve())])
    try:
        state_case = "CASE substr(FIPS, 1, 2) " + " ".join(f"WHEN '{fips}' THEN '{state}'" for fips, state in STATES.items()) + " END"
        LOG.info("Reading unique existing-model covariates: %s", covariates_csv)
        connection.execute(f"""
            CREATE TABLE model AS
            SELECT tile_field_ID, try_cast(year AS INTEGER) AS year,
                   split_part(trim(FIPS), '.', 1) AS FIPS, {state_case} AS STATE_CODE,
                   try_cast(unscaled_yield AS DOUBLE) AS unscaled_yield,
                   try_cast(nccpi3corn AS DOUBLE) AS nccpi3corn,
                   try_cast(vpdmax_7 AS DOUBLE) AS vpdmax_7,
                   try_cast(tillage_prop_01 AS DOUBLE) AS legacy_tillage_prop_01
            FROM read_csv(?, all_varchar=true)
        """, [str(covariates_csv.resolve())])
        duplicate = connection.execute("SELECT tile_field_ID, year FROM model GROUP BY ALL HAVING count(*)>1 LIMIT 1").fetchone()
        if duplicate:
            raise ValueError(f"Duplicate model field-year key: {duplicate}")
        LOG.info("Joining complete T8 history before sampling: %s", lag_csv)
        lag_select = ", ".join(f"try_cast(l.{name} AS DOUBLE) AS {name}" for name in PREDICTORS.values())
        connection.execute(f"""
            CREATE TABLE eligible AS
            SELECT m.*, {lag_select}
            FROM read_csv(?, all_varchar=true) l
            JOIN model m ON m.tile_field_ID=l.tile_field_ID AND m.year=try_cast(l.year AS INTEGER)
            WHERE try_cast(l.tillage_01_prop_T8 AS DOUBLE) IS NOT NULL
              AND m.STATE_CODE IS NOT NULL AND m.tile_field_ID<>''
              AND isfinite(m.unscaled_yield) AND isfinite(m.nccpi3corn) AND isfinite(m.vpdmax_7)
        """, [str(lag_csv.resolve())])
        complete = " AND ".join(f"isfinite({name})" for name in PREDICTORS.values())
        connection.execute(f"DELETE FROM eligible WHERE NOT coalesce(({complete}), false)")
        duplicate = connection.execute("SELECT tile_field_ID, year FROM eligible GROUP BY ALL HAVING count(*)>1 LIMIT 1").fetchone()
        if duplicate:
            raise ValueError(f"Duplicate lag field-year key: {duplicate}")
        connection.execute("""
            CREATE TABLE eligible_fields AS
            SELECT STATE_CODE, tile_field_ID, count(*) AS usable_observations,
                   min(year) AS first_usable_year, max(year) AS last_usable_year
            FROM eligible GROUP BY STATE_CODE, tile_field_ID HAVING count(*) >= ?
        """, [min_observations])
        eligible_counts = dict(connection.execute("SELECT STATE_CODE, count(*) FROM eligible_fields GROUP BY STATE_CODE").fetchall())
        shortages = {state: eligible_counts.get(state, 0) for state in STATES.values() if eligible_counts.get(state, 0) < per_state}
        if shortages:
            raise ValueError(f"Insufficient eligible fields for {per_state} per state: {shortages}")
        LOG.info("Sampling %s fields per state with seed %s", per_state, seed)
        connection.execute("""
            CREATE TABLE selected_fields AS
            SELECT * EXCLUDE (sample_rank) FROM (
              SELECT *, row_number() OVER (
                PARTITION BY STATE_CODE ORDER BY md5(? || ':' || tile_field_ID), tile_field_ID
              ) AS sample_rank FROM eligible_fields
            ) WHERE sample_rank <= ?
        """, [str(seed), per_state])
        connection.execute("""
            CREATE TABLE cohort AS SELECT e.* FROM eligible e
            JOIN selected_fields s USING (STATE_CODE, tile_field_ID)
        """)
        rows_by_year = dict(connection.execute("SELECT year,count(*) FROM cohort GROUP BY year ORDER BY year").fetchall())
        if 2016 not in rows_by_year:
            raise ValueError("The common cohort must include the existing model's 2016 reference year.")
        key_rows = connection.execute("SELECT tile_field_ID,year FROM cohort ORDER BY tile_field_ID,year").fetchall()
        key_hash = hashlib.sha256("".join(f"{field},{year}\n" for field, year in key_rows).encode()).hexdigest()
        cohort_csv = output_dir / "common_cohort.csv"
        fields_csv = output_dir / "selected_fields.csv"
        connection.execute("COPY (SELECT * FROM cohort ORDER BY STATE_CODE,tile_field_ID,year) TO ? (FORMAT CSV, HEADER)", [str(cohort_csv.resolve())])
        connection.execute("COPY (SELECT * FROM selected_fields ORDER BY STATE_CODE,tile_field_ID) TO ? (FORMAT CSV, HEADER)", [str(fields_csv.resolve())])
        variants = []
        common_fields = "tile_field_ID,FIPS,STATE_CODE,year,unscaled_yield,nccpi3corn,vpdmax_7"
        for label, predictor in PREDICTORS.items():
            path = output_dir / f"model_input_{label}.csv"
            # The existing fitter and all of its interactions use this one input slot.
            # Each file supplies exactly one exposure, never a combination of lags.
            connection.execute(f"COPY (SELECT {common_fields},{predictor} AS tillage_prop_01 FROM cohort ORDER BY STATE_CODE,tile_field_ID,year) TO ? (FORMAT CSV, HEADER)", [str(path.resolve())])
            with path.open(newline="", encoding="utf-8") as handle:
                reader = csv.DictReader(handle)
                output_rows = list(reader)
                assert not any(name.startswith("tillage_01_prop_T") for name in reader.fieldnames)
            actual_keys = sorted((row["tile_field_ID"], int(row["year"])) for row in output_rows)
            if actual_keys != key_rows:
                raise RuntimeError(f"Field-year cohort changed for {label}")
            variants.append({
                "label": label, "source_predictor": predictor, "fitter_input_column": "tillage_prop_01",
                "input_csv": path.name, "sha256": sha256(path), "row_key_sha256": key_hash,
                "display_formula": f"unscaled_yield ~ {predictor} * vpdmax_7 + {predictor} * nccpi3corn + factor(year) + (1|tile_field_ID)",
                "row_count": len(output_rows),
            })
        comparison = connection.execute("""
            SELECT count(*) FILTER (WHERE abs(tillage_prop_01 - legacy_tillage_prop_01)>1e-10),
                   max(abs(tillage_prop_01 - legacy_tillage_prop_01)) FROM cohort
        """).fetchone()
        manifest = {
            "seed": seed, "per_state": per_state, "states": sorted(STATES.values()),
            "minimum_usable_T8_observations_per_field": min_observations,
            "eligible_fields_by_state": eligible_counts,
            "selected_fields_by_state": dict(connection.execute("SELECT STATE_CODE,count(*) FROM selected_fields GROUP BY STATE_CODE ORDER BY STATE_CODE").fetchall()),
            "selected_rows_by_state": dict(connection.execute("SELECT STATE_CODE,count(*) FROM cohort GROUP BY STATE_CODE ORDER BY STATE_CODE").fetchall()),
            "rows_by_year": rows_by_year, "row_count": len(key_rows), "row_key_sha256": key_hash,
            "source_lag_csv": str(lag_csv.resolve()), "source_lag_sha256": sha256(lag_csv),
            "source_covariates_csv": str(covariates_csv.resolve()), "source_covariates_sha256": sha256(covariates_csv),
            "common_cohort_sha256": sha256(cohort_csv), "selected_fields_sha256": sha256(fields_csv),
            "annual_share_comparison_to_existing_input": {"rows_different_above_1e_10": comparison[0], "max_abs_difference": comparison[1]},
            "duckdb_version": duckdb.__version__, "variants": variants,
            "notes": [
                "Stratified random field sample without replacement, using a seeded MD5 ordering within each state.",
                "Field units are the existing model's tile_field_ID units; ownership-level farm identifiers are unavailable.",
                "Every model uses the same fields and years with complete T8 history and finite yield, NCCPI and July VPD.",
                "Each model input contains exactly one selected exposure in the existing tillage_prop_01 slot, replacing its main effect and both interactions.",
                "Existing Gaussian model, fixed year effects (reference 2016), field random intercept, standardization and prior-construction rules are reused.",
                "The original 26-per-unit tillage prior rule is applied to the selected exposure's raw units and sample SD.",
                "Equal fields per state describes this pilot, not population-proportional representation.",
            ],
        }
        (output_dir / "sample_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        return manifest
    finally:
        connection.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lag-csv", required=True, type=Path)
    parser.add_argument("--covariates-csv", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--per-state", type=int, default=100)
    parser.add_argument("--seed", type=int, default=20261023)
    parser.add_argument("--min-observations", type=int, default=2)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        manifest = prepare(args.lag_csv, args.covariates_csv, args.output_dir, args.per_state, args.seed, args.min_observations)
    except Exception:
        LOG.exception("Tillage lag pilot preparation failed")
        return 1
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
