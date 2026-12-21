# SCYM soy predictions, November 19, 2026

## December 3 correction to July VPD

The November run supplied 18, 20, and 22 directly to the transformation for
the frozen soybean model's July VPD input. The corresponding inputs on the
kPa scale are 1.8, 2.0, and 2.2. Across the November run, 26,019,655 of
31,983,903 median yield predictions were negative.

The corrected run is staged at
`/mnt/scratch/weave151/scym-soy-predictions-20261203-kpa`. Its
`vpdmax_7_raw` column is in kPa and its `vpdmax_7` column is standardized
using the frozen neighborhood training input. Production uses the original
632 fits and 21 scenarios per field. After validation, the publication job
targets `Extended_Prediction_corrected_VPD_2026-12-03` beside the original
`Extended_Prediction` folder on Google Drive. The publication job verifies
the uploaded county CSVs against their completion checksums.

Pilot job `22261844` produced 42 field-scenario rows in county 17069. The
corrected medians ranged from 2,971.52 to 3,674.25. The original pilot ranged
from -4,848.39 to -2,154.70. An independent check reproduced each standardized
July VPD value from the frozen CSV and verified the quantiles and CDF bounds.
Production array `22262057` covers the 632 counties. Follow-up job `22262059`
checks completion and dispatches retries or the validation and upload job.
The run directory records subsequent job IDs in `submissions.txt` and the
Drive file hashes in `remote.json` after transfer.

## Original run

Predictions use the county fits and frozen inputs in
`/mnt/scratch/Viens_AgroEco_Lab/jobs/soy/2026-10-23`.
The run directory is `/mnt/scratch/weave151/scym-soy-predictions-20261119`.

## Submission

- Array `21377561` covers the 620 models saved at submission.
- Array `21377562` covers the other 12 counties after fitting array `21377308`
  ends. A county whose fit remains unavailable exits with status 75.
- Report `21377563` runs after both prediction arrays end and writes `results.json`.
- HPCC determines concurrency. Each task requests four CPUs, 128 GB, four hours,
  and `intel18` hardware.

## Prediction specification

The script is `scripts/model/Extended_county_predict_scym_soy.R`.
It preserves the existing soy scenarios and summaries, adapting their VPD units
and preprocessing to the SCYM fitting code.

- Seven RCI scenarios use 0, 2.24, 3.1, 3.95, 4.5, 5.2, and the field's historical
  mean, crossed with July VPD 18, 20, and 22 hPa. The original scenario labels
  are retained. Mean RCI stays at the field's historical mean in every scenario.
- Prediction year is 2016, encoded as 6 to match fitting.
- Scaling uses the full frozen neighborhood input before complete-case filtering.
  Within-field decomposition follows scaling, exactly as in the staged fitter.
  Negative responses remain included when retained during fitting.
- Reconstructed model columns must match `fit$data` before prediction. The saved
  brms object contains columns used by the formula. Annual RCI itself is omitted
  from that object, and its derived mean and within-field columns are checked.
- Predictions include fitted field effects and Gaussian residual variation.
  Four `posterior_predict` calls use all retained posterior draws. These fits
  provide 30,000 predictive samples per scenario across the four repetitions.
- Outputs contain the existing predictive quantiles and CDF values at
  0.75–1.25 times the field's observed median yield. Raw RCI and VPD columns are
  included alongside the standardized covariates.

Completion is tracked separately from fit convergence. The fit diagnostics have
not been reviewed for this run. Yield values retain the source dataset's units.

## Validation and resume

The two-field pilot for 17069 produced 42 rows. All seven saved model columns
matched the reconstructed training data. Batched `posterior_epred` matched
fieldwise calls with maximum absolute difference zero. An independent CSV check
verified scenario counts, VPD levels, finite ordered quantiles, and probabilities
between zero and one. Pilot artifacts are under `pilot/17069`.

Production predicts 16 fields per batch. Each batch is committed through a file
rename, and reruns skip committed batches. Input and fit MD5 values, scenario
settings, and batch size must match the saved identity. The frozen script SHA256
is recorded in `plan.json`. Each county has an NFS-backed advisory lock.

County artifacts are under `counties/<FIPS>/`, including `identity.rds`, batch
CSVs, `complete.json`, and
`extended_predict_scym_soy_county_upside_downside_<FIPS>.csv`.
Slurm logs are `logs/predict-<array>_<task>.log`. A saved county model is required
before a task starts. Model files and fitting checkpoints remain the fit inputs.

## November 21 recovery

The first prediction wave completed 357 counties. Another 265 had committed
batches and were resumed as array `21498831`, with report `21498832`.

Ten county model files failed `readRDS`: 17053, 17165, 18031, 18053, 19103,
39091, 46077, 46083, 46115, and 55095. Every source fitting job logged completion
of checkpoint 11 and then timed out. Each model modification time matched that
timeout within one second. The files were interrupted during final serialization.
Earlier file-existence checks counted these truncated models as completed fits.

Recovery records and scripts are under `model-recovery-20261121` in the prediction
run directory. Pilot 17165 reconstructed the completed fit, wrote a temporary RDS,
reloaded it, verified 7,500 finite intercept draws, and compared expected predictions
before and after serialization with zero difference. All sampling checkpoint and
CmdStan output file sizes and modification times remained unchanged. The original
truncated model is preserved as `output_model.corrupt-20261121`.

Array `21499201` reconstructs the other nine models from their frozen source,
inputs, and completed checkpoints. Publication uses a validated temporary file
and rename. Each recovery verifies that sampling files were unchanged. Array
`21499202` then attempts predictions for all ten recovered counties. It requires
a successful recovery receipt and preserves the failed prediction identity before
creating an identity for the recovered model. These counties had no committed
prediction batches. Report `21499203` waits for this recovery prediction wave and
the 265-county resume wave before refreshing the overall results.

## November 23 resume wave

Array `21642341` resumes the 94 counties still missing `complete.json` after
November 21. The other 538 counties are complete. This wave uses the frozen
prediction script and existing identities, skipping committed 16-field batches.
Resources remain four CPUs, 128 GB, four hours, and `intel18` per task.
Report `21642342` waits for the array to end before refreshing `results.json`.
Frozen county list, submission records, and logs are under `resume-20261123`
in the prediction run directory. Both jobs were confirmed queued at submission.

## November 24 resume and model diagnostics

Live inspection found 603/632 counties complete, covering 1,360,737 fields and
28,575,477 scenario rows. All 29 unfinished tasks in the November 23 wave timed
out at four hours; each retained committed batch CSVs. No jobs were active before
the new submission. Completed receipts reported a maximum batched/fieldwise
expected-prediction difference of 3.638e-12.

Array `21719291` resumes those 29 counties with an eight-hour limit and the same
frozen prediction script, identities, four CPUs, 128 GB, and `intel18` constraint.
Report `21719292` refreshes prediction `results.json` after the array ends.
Submission records and logs are under `resume-20261124`.

The separately authorized diagnostic scan covers all 632 saved fits. Pilot
`21719348` checks 17069; array `21719360` covers the other 631 counties only after
the pilot exits successfully, with at most eight concurrent tasks. Each task
requests one CPU, 128 GB, two hours, and `intel18` (the 17069 pilot uses 16 GB).
Report `21719361` aggregates
the pilot and full scan. Scripts, frozen county lists, hashes, logs, and outputs
are under `diagnostics-20261124` in the prediction run directory. Local script
copies are in `../.out/scym-soy-20261124` relative to the research workspace.

The scan computes rank-normalized R-hat and bulk/tail ESS for every saved
parameter, including field effects. Screening criteria are R-hat <= 1.01,
ESS >= max(400, 100 times the chain count), no divergences, no treedepth hits
(limit 10), and E-BFMI >= 0.3 in each chain. Missing sampler diagnostics are
explicitly reported as incomplete rather than passed. Per-county artifacts
include parameter and sampler CSVs plus `diagnostics.json`; aggregate results
are written to `diagnostics-20261124/results.json`. This screens computational
convergence; it does not establish predictive accuracy. All 632 frozen fitter
scripts matched SHA256 `dcf73e98da9b3a9aa71dd9f5d6f419bd43677d5ab007d2f8e78146b4dff1638e`.
Inspection of 17069 confirmed three chains with 2,500 saved post-warmup draws
per chain and the six expected sampler diagnostics, including energy.
Prediction completion
and fit diagnostic status remain separate.

The diagnostic pilot completed successfully as a computation, but 17069 failed
the convergence screen: 7,831/7,832 saved parameters were flagged; maximum
rank-normalized R-hat was 2.142794, minimum bulk ESS 3.9195, and minimum tail ESS
10.5570. The sampler had zero divergences, 831/7,500 draws at treedepth 10,
and chain E-BFMI values 0.6464, 0.5840, and 0.6325. All population/scale terms
except residual sigma were flagged, including within-RCI (R-hat 1.04457,
bulk ESS 54.44) and mean-RCI (R-hat 1.51027, bulk ESS 5.56). Independent Python
counts from the emitted parameter/sampler CSVs confirmed the parameter flags,
treedepth hits, and divergence total. Treat this county's predictions as
provisional pending model remediation; successful prediction checks do not
resolve poor posterior mixing. This finding is specific to the pilot until
the full scan finishes. The full diagnostic array became eligible after the
pilot succeeded and was queued for scheduler priority at the final check.
The first resumed prediction task was running. Local pilot receipt:
`../.out/scym-soy-20261124/pilot-17069-diagnostics.json`.
