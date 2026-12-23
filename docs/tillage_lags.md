# Lobell tillage history windows

`pipelines/lobell/tillage_field_year_lags.yml` post-processes
`lobell_tillage_field_year.csv` after both the 2005–2010 and 2011–2016 jobs.
It preserves the source columns and appends `tillage_prop_01` and four sums,
before yield, crop, soil, climate, or county filtering.

The annual share follows the existing model-input definition:

```text
tillage_prop_01 = tillage_1_prop / (tillage_0_prop + tillage_1_prop)
```

Both input proportions must be finite numbers in [0, 1], with a positive sum.
Missing, invalid, or all-nodata proportions yield a blank annual share.
Annual shares use the existing model-input precision of 12 significant digits.

For each `tile_field_ID` and calendar year T:

| Output column | Inclusive years | Required annual values | First possible year with history from 2005 |
| --- | --- | --- | --- |
| `tillage_01_prop_T1` | [T−1, T] | 2 | 2006 |
| `tillage_01_prop_T3` | [T−3, T] | 4 | 2008 |
| `tillage_01_prop_T5` | [T−5, T] | 6 | 2010 |
| `tillage_01_prop_T8` | [T−8, T] | 9 | 2013 |

These are sums: T8 can range from 0 through 9. A sum is blank if any required
calendar year or annual value is missing. Zero is a valid annual value. Windows
are computed independently by field and cannot cross field or tile boundaries.
Rows removed upstream by the normalizer's ten-classified-pixel filter count as
missing years; they are not filled with zero. An incomplete lag does not remove
the current field-year row.

Both source jobs share the per-tile-year directory and normalize the combined
CSV from that directory. Run this post-process only after both jobs finish.
The first possible years above also depend on actual valid coverage for each
field. A field beginning later than 2005 needs its own complete history.

The output is `data/lobell/tillage/lobell_tillage_field_year_lags_v1.csv` under
`env.basedir`, with a companion `.summary.json`. The summary records rows by
year, field count, annual missingness, the window definitions, and missing sums.
`stage.lobell_tillage_field_year_lags_v1` documents the product in the data catalog.

When the staged source already exists, the post-process can run directly:

```powershell
python scripts/model/build_lobell_tillage_lags.py `
  --input-csv "<data>/lobell/tillage/lobell_tillage_field_year.csv" `
  --output-csv "<data>/lobell/tillage/lobell_tillage_field_year_lags_v1.csv" `
  --summary-json "<data>/lobell/tillage/lobell_tillage_field_year_lags_v1.summary.json" `
  --work-dir "<work>/tillage-lags" --verbose
```

The script uses the Python standard library. SQLite orders unsorted source rows
on disk and enforces unique `(tile_field_ID, year)` keys; the rolling calculation
holds at most nine calendar years for one field. Existing source files are read
without modification. The annual model-input assembly and fitting paths remain
independent of this post-process; using the lag variables in a model requires
joining this output on `(tile_field_ID, year)` and selecting a lag predictor.

Run the focused checks with:

```text
python -m unittest discover -s tests -p test_lobell_tillage_lags.py -v
```

## Historical-data run, October 23, 2026

Built the full eligible native-grid history from the read-only catalog
`D:/data/tillage-native.duckdb`, view `lobell.tillage_native_field_year`.
That view applies `CLASSIFIED_COUNT >= 10`, matching the upstream eligibility
threshold, before any yield or model joins. The native source README and the
run receipt identify the sampling grid and input collection.

The output contains **13,234,378 rows**, **1,742,213 fields**, and years
**2005–2016**. All current annual shares are valid; history gaps and initial
years account for missing lag sums.

| Feature | Rows with a complete window |
| --- | ---: |
| `tillage_01_prop_T1` | 7,919,938 |
| `tillage_01_prop_T3` | 4,125,472 |
| `tillage_01_prop_T5` | 2,329,613 |
| `tillage_01_prop_T8` | 916,227 |

Output directory:
`D:/data/staged/lobell/model-field-year/tillage-lags-v1/`.
The main file is `lobell_tillage_field_year_lags_v1.csv`; its companion summary,
`run_receipt.json`, and `sample_2013.csv` provide counts, validation and examples.
The normalized native-history source export is retained under `work/`.

Four focused tests passed. An independent DuckDB calendar-range calculation
using the original Parquet annual shares checked every output row and all four
windows: **zero mismatches** at absolute tolerance `1e-10`; maximum observed
rounding difference was below `5.01e-12`. Annual shares also matched the original
stored shares. The receipt records code and data SHA256 checksums. The direct
post-process was run locally; the full upstream orchestration chain was not rerun.
