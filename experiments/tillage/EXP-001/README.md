# EXP-001 | Corn tillage baseline

Establish a SCYM corn baseline for comparison with later models. Follow the [tillage defaults](../README.md).

## Run03 | Five calendar lags

Continue the same baseline comparison on 2010-2016 outcomes using run03.py
and the frozen run01 sources. Keep N >= 3 across all prior years and require
two remaining outcomes per field. Reuse folds. Expect 68,635 observations,
17,570 fields and 648 counties. Refit M0-M3 alongside M4.

M4 uses X for til_1_T and drops the identically zero current missing flag.
For k = 1 through 5, include til_1_Tminus{k} and til_NA_Tminus{k} across all
crops, with known high tillage as the reference. Count older unknown years
separately. Keep the other M0 controls. Inspect lag correlations, compare
test RMSE and MAE, and use a county-clustered Wald F test for equal prior
coefficients. Report covariance-based sums for the five prior years and
for all six years. M2 includes older history, so this test concerns only
the five lags in M4. This is a predictive baseline, not causal inference.

Stage 02 saves raw sample covariance and Pearson correlations for the 11
indicators, ranked pairs, and fixed-design VIFs on all data and each training
fold. VIFs account for state-year intercepts, other indicators and controls.
Flag absolute r >= 0.80 or indicator VIF >= 5 for review. Reject rank loss.
These are screening thresholds. No automatic term selection. The input
covariance matrix differs from the fitted coefficient covariance in results.

## Run02 | Historical share versus count (commit 878402e)

Freeze the run01 parent files using the SHA-256 digests in config.yaml.
Run run02.py for stages 00-02 together. It checks the parent snapshots,
retains observations with N >= 3 classified prior calendar years, then
requires two eligible corn outcomes per field. Preserve the original folds
and do not replace excluded fields. For every candidate use 73,442 rows,
17,602 fields and 648 counties. M3 adds X and H = D/N to M0. Compare
M3 with M2 for share versus count and both with M1 for added information.
A unit change in H spans 0 to 100 percent. Divide by ten for a ten-point
change. Remaining unknown prior years stay in every model.

## Original question

Does the number of prior low-tillage years improve SCYM corn yield predictions beyond current tillage alone?

- **Current tillage** $X_{it}=1$ when `tillage_prop_01 > 0.5` and $0$ otherwise for observed years.
- **Prior exposure** $D_{it}=\sum_{j<t} X_{ij}$ counts all observed low-tillage years across crops, with equal weight. Track unknown prior years separately.

Fit three models with July VPD, NCCPI, corrected RCI, state-year effects and a field random intercept. M0 uses these controls alone. M1 adds $X_{it}$. M2 adds $D_{it}$ to M1.

Use five field-level folds with seed 1234. Report training and test RMSE and MAE on identical splits across models. Report tillage coefficients with 95% confidence intervals.

## Inputs

Use [the catalog references](sources.yaml) from the December 19 pilot.
Build history from the full tillage sequence before joining corn outcomes
or restricting to years with corrected RCI. Join on tile and field, plus
year where applicable. Use the separate complete-history RCI, matching
T_year to the harvest year. Check unmatched keys and coverage by state
and year. Validate VPD scale by source.

## Corn yield

Preserve `corn_yield_mean` and derive the response `corn_yield_bu_ac` once
using the project conversion in `stage.scym_corn_field_year_v1`.

```text
corn_yield_bu_ac = corn_yield_mean / 100 * 0.51 * 1000 / 25.4 / 2.47105
```

The harvest index is fixed at 0.51. Check that 2,000 stored units give
162.511808 bu/ac, zero stays zero and missing values remain missing.
Report yield predictions, tillage contrasts, RMSE and MAE in bu/ac.
Round only for display.

## Pilot population and model

Use 2005-2016 in IL, IN, IA, MI, MN, MO, OH, SD and WI. Select up to
2,000 fields per state after requiring at least two eligible corn years.
Use all eligible observations on sampled fields. No county-size exclusion.
This selection can differ from the December pilot, which sampled before
matching RCI. Save the selected fields and folds for later experiments.

M0 includes July VPD in kPa, corn NCCPI, annual corrected RCI, the number
of unknown prior years, a fixed intercept per state-year and a random field
intercept. M1 adds X. M2 adds X and D to M0. D counts prior observed low
years across all crops, including nonconsecutive years. Each calendar year
since 2005 without a usable classification contributes to the unknown count.
Exclude missing current classifications. At fixed state-year and unknown
count, one additional low year replaces one known high year.

Fit Gaussian models by maximum likelihood. Use county-clustered 95% intervals.
Fold 0 fits all sampled fields for coefficients and AIC/BIC. Folds 1-5
estimate conditional training errors and unseen-field test errors. Pool
errors by observation. The primary comparison is M2 versus M1 on the same
test rows. This estimates predictive value, not a causal adoption effect.

## Running the pilot

The Python-only workflow uses Python 3.12.14 and uv.lock. From this directory
run the local synthetic test and preview the 30 tasks.

```bash
bash setup.sh
.venv/bin/python smoke.py
.venv/bin/python schedule.py --dry-run --run-id 2026-12-22-run03
```

On Windows use `uv sync --frozen --python 3.12.14` and
`.venv\Scripts\python.exe`. The smoke test mocks Drive transfers. It includes
one deliberately failed inventory check and a warning for unknown history.

On HPCC, use clean published checkouts on shared storage, run setup.sh and
set CATALOG to the absolute path of the pinned landcore-data-catalog checkout.
Set RCLONE to the executable if it is outside PATH. The gdrive remote must
be configured unless EXP_INPUT_CACHE points to a local mirror containing
the same Data/ETL paths. Stage 00 verifies the same catalog hashes in either
case. Use a fresh ID and keep both checkouts fixed while jobs run.

```bash
run=2026-12-22-run03
.venv/bin/python schedule.py --run-id "$run" --catalog "$CATALOG" --submit --prepare-only
.venv/bin/python schedule.py --run-id "$run" --status
# After reviewing validation/input_validation.json and input/*.csv
.venv/bin/python schedule.py --run-id "$run" --catalog "$CATALOG" --resume
# After reviewing results/report.pdf and confirming drive_root in config.yaml
.venv/bin/python schedule.py --run-id "$run" --catalog "$CATALOG" --resume --archive
```

Each model-fold worker runs stages 03-06 sequentially in one Slurm array
element. The parent filter and validation share one job. Stages 07-08 run separately. Retry failed tasks with
`--retry-failed` after the previous jobs finish. Archive verification writes
`verified.json` in scratch. Keep scratch until verification succeeds.

## Review before interpretation

Check the producer legend for class orientation, the suitability of the
soybean-trained mapping for corn, missing history by state and year, and
the scale of both VPD sources. Inspect extreme yields and coverage losses
before changing exclusion rules. The pilot uses all finite nonnegative
yields, including zero. See the [shared procedure](../../README.md).

## Exploratory crop check after Run03

Run crop-check.py from a separate output directory using the same environment.
Pass the absolute run directory followed by the folder of 87 CSV tiles from
`gdrive:Data/ETL/field-year-dominate-crop`. The script fingerprints the inputs,
checks unique matches and uses each retained field once per year, 2008-2016.
Use [USDA CDL classes](https://www.nass.usda.gov/Research_and_Science/Cropland/Method/cropland.pdf#page=28)
1 for corn and 5 for soybean. Dominance is the largest pixel count, with ties
resolved to the smallest code. Repeat the comparison at crop_share >= 0.80.
Report low tillage among classified years and missingness among all years.
Paired comparisons give equal weight to fields observed under both crops.
Use 2013-2016 outcome years for the complete five-lag crop breakdown.
Crop data do not enter the fitted Run03 models. This check is descriptive.
