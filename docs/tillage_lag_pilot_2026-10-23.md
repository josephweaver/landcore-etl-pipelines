# Nine-state tillage lag pilot, October 23, 2026

The user confirmed 100 randomly selected fields per state and separate models
for each lag. Field units are the existing `tile_field_ID` units; ownership-level
farm identifiers are unavailable.

Five **separate pooled models** use the same 900 fields and 2,798 field-year
observations: annual `tillage_prop_01`, and `tillage_01_prop_T1`, T3, T5 and T8.
A model includes one selected exposure at a time, with both of its interactions.

Every observation has complete inclusive T8 history and finite yield, NCCPI and
July VPD. Every field has at least two usable observations. Shorter lags and the
annual baseline use this same restricted cohort. Sample seed: **20261023**,
using a seeded MD5 ordering of field IDs within each state, without replacement.
The cohort covers 2013–2016, with 366 / 758 / 859 / 815 observations respectively.
Equal fields by state do not imply equal observations or population weighting.

| State | Eligible fields | Selected fields | Selected observations |
| --- | ---: | ---: | ---: |
| IA | 33,197 | 100 | 375 |
| IL | 24,381 | 100 | 363 |
| IN | 18,364 | 100 | 362 |
| MI | 6,605 | 100 | 200 |
| MN | 21,257 | 100 | 292 |
| MO | 6,001 | 100 | 273 |
| OH | 19,537 | 100 | 287 |
| SD | 10,714 | 100 | 282 |
| WI | 4,243 | 100 | 364 |

## Existing model and substitution

For each selected exposure X, the existing Gaussian model is:

```text
yield ~ X * July_VPD + X * NCCPI + factor(year) + (1 | tile_field_ID)
```

The current `Neighborhood_fit_chkptstanr.R` and `direct_centered_fit.R` run
unchanged from hashed snapshots. Each model gets a separate CSV containing one
chosen exposure in the fitter's existing `tillage_prop_01` input slot. This
replaces the main effect and both interactions together; the other lag columns
are absent. `common_cohort.csv` retains all exposures for audit.

Fitted R objects retain the internal coefficient name `tillage_prop_01`.
The collected tables relabel it with the selected predictor. Each fit's
`exposure_manifest.json` records the mapping, input hash and displayed formula.

The model keeps predictor standardization, fixed year effects with 2016 as
reference, a field random intercept, and the existing prior-construction rules.
The original tillage main-effect prior rule of 26 per raw exposure unit uses the
chosen exposure's SD; a cumulative sum's unit differs from an annual share's.
Interactions retain their existing defaults. No state/county effects are added.

Sampling: four chains, 1,000 warmup and 2,500 retained iterations per chain,
seed 1234, `adapt_delta=0.90`, direct centered sampling. Allocation: four CPUs,
16 GB, one hour per model, up to two concurrent models.

## Sources and checks

Lag history comes from the October 23 external-drive output. Existing yield,
NCCPI, July VPD and FIPS come from the unique production `joined_output` table
in the recovered HPCC `recovery/join.sqlite3`, restricted to 2013–2016 before
joining lag history. No county-neighborhood expansion duplicates field-years.
Annual shares in the selected cohort exactly match the existing model inputs.

SHA256 checks verify source transfer, selected files, staged code and common
field-year keys. Five focused preparation/report tests pass: reproducibility,
balanced states, identical model cohorts, single exposure substitution, shortages,
duplicate rejection, coefficient relabeling/unit conversion and cohort mismatch
detection.

## Execution

- Local root: `D:/data/model-experiments/20261023-tillage-lag-pilot/`.
- HPCC root: `/mnt/scratch/weave151/tillage-lag-pilot-20261023/`.
- Fit array: **19701815**, indices 0–4 = annual / T1 / T3 / T5 / T8.
- Dependent report: **19701919**, after all fit tasks end, including failures.
- At submission the fits were waiting for scheduler priority.

Later on October 23, the user requested cancelling all other `weave151` jobs.
Cancelled 582 jobs (63 running and 519 pending), keeping all five tasks in pilot
array `19701815` and dependent report `19701919`. Follow-up inventory confirmed
no other jobs remained; the pilot still awaited scheduler priority at that check.
`other_jobs_cancellation_20261023.json` records the inventory and cancellation
commands in the HPCC and local pilot roots.

Automatic collection runs in a hidden local Python process (initial PID 27336).
Its script and live state are under
`C:/Joe Local Only/College/Research/.out/tillage-lag-pilot-20261023/`:
`watch.py`, `status.json`, `watch.log`, `watch.error.log`, and
`watcher_process.json`. Once the fit tasks finish, it regenerates the report,
archives the fit artifacts on HPCC, downloads them to the local root, and checks
the archive and every extracted file against SHA256 manifests.
`archive_verification.json` records successful local preservation;
`results.json` separately records whether all five fits passed convergence.

Each fit must retain 2,798 observations and 900 fields. The convergence screen
requires every parameter's finite R-hat below 1.01, bulk/tail ESS at least 400,
zero divergences and treedepth-limit hits, and E-BFMI above 0.3. The original-scale
prediction-export check must also pass. Completion and convergence are separate.

Reports: `models.csv`, `fixed_effects.csv`, `tillage_effects.csv`, `results.json`.
The main tillage coefficient is conditional on mean July VPD and NCCPI; its
interactions modify that association. Standardized and raw-unit coefficients
are labeled separately. Convergence does not establish predictive ranking or
causal effects.

Code: `scripts/model/prepare_tillage_lag_pilot.py`,
`fit_tillage_lag_pilot.sbatch`, and `summarize_tillage_lag_pilot.py`.

```text
python -m unittest discover -s tests -p "test_tillage_lag_pilot*.py" -v
```
