# Yield–tillage model: experiment notes

## Preliminary run completion — recorded October 8, 2026

The full 738-county run finished on October 3, 2026. This is a preliminary
computational result; review of the failed processes and interpretation of the
model results are pending.

### Model and sampling settings

- County-neighborhood yield model using the `annual` variant, fixed year effects,
  and 2016 as the reference year.
- Direct centered CmdStan sampling with response translation and informed,
  dispersed initial values. Original model priors were preserved.
- Four chains per county, each with 1,000 warmup iterations and 2,500 retained
  posterior draws: **10,000 retained draws per completed county**.
- Seed 1234, `adapt_delta = 0.90`, maximum treedepth 10.
- All 738 county inputs were rebuilt from the preserved upstream archive. The
  rebuilt 18067 and 29127 inputs matched their preserved reference files exactly.

### Completion summary

| Outcome | Counties | Meaning |
| --- | ---: | --- |
| Completed and passed diagnostics | 729 | All four chains completed and all diagnostic checks passed. |
| Completed sampling but failed diagnostics | 7 | Posterior draws and fitted outputs exist, but these fits require review. |
| Failed before sampling | 2 | Input data lacked the required reference year, 2016. |
| Total attempted | 738 | 736 completed sampling; 729 passed the full screen. |

The 729 passing fits had county-level maximum R-hat values ranging from
**1.001525 to 1.009040**. Passing required all parameter R-hat values to be finite
and below 1.01, bulk and tail effective sample sizes of at least 400, zero
divergences, zero treedepth-limit hits, and minimum chain E-BFMI above 0.3.
Original-scale prediction compatibility was also checked during export.

Passing these checks establishes computational convergence under this screen;
scientific interpretation and model adequacy still require review.

### Exceptions requiring review

FIPS identifies the focal county; row counts refer to its neighborhood input.

| FIPS | Input rows | Outcome / reason flagged |
| --- | ---: | --- |
| 19051 | 31,502 | Sampling completed. Maximum R-hat **1.010200**; one parameter exceeded 1.01. Zero divergences. |
| 26003 | 63 | Sampling completed. **3 divergences**; maximum R-hat 1.002550. |
| 26009 | 431 | Sampling completed. **1 divergence**; maximum R-hat 1.003822. |
| 29017 | 551 | Failed before sampling: 2016 absent. Available years: 2006, 2009, 2012. |
| 29187 | 547 | Failed before sampling: 2016 absent. Available years: 2006, 2007, 2009, 2010, 2014. |
| 46063 | 86 | Sampling completed. **127 divergences**; maximum R-hat **1.011619**, with two parameters exceeding 1.01. |
| 46103 | 74 | Sampling completed. **45 divergences** and minimum E-BFMI **0.207281**, below 0.3; maximum R-hat 1.006776. |
| 46105 | 429 | Sampling completed. **4 divergences**; maximum R-hat 1.004851. |
| 46137 | 516 | Sampling completed. **8 divergences**; maximum R-hat 1.003151. |

None of the seven completed but flagged fits had treedepth-limit hits. Their
Slurm tasks were marked failed because the post-fit diagnostic screen failed;
this does not mean their sampling was incomplete. Eight of the nine exceptions
have fewer than 600 neighborhood rows; whether sparse data explain their
problems remains to be reviewed.

### Execution history and result locations

The first 12-neighborhood wave initially produced eight passing fits and four
output failures after the lab research storage reached its hard quota. Those
four were rerun in scratch and all passed. The subsequent array attempted the
remaining 726 counties, yielding 717 passes and the nine exceptions above.
The resolved storage failures are separate from the nine outstanding exceptions.

- Main array: `18232025`; final report job: `18232026`.
- Main run root:
  `/mnt/scratch/weave151/tillage-direct-20261001-all-counties`
- Overall summaries: `results.json`, `results.csv`, and `needs-attention.json`
  in the main run root. These include the 12 reused first-wave fits.
- New fit outputs: `fits/<FIPS>/` in the main run root; diagnostics are in
  `run/chkpt/diagnostics.json` beneath each fit directory.
- The eight original passing fits remain under
  `/mnt/research/Viens_AgroEco_Lab/projects/tillage-direct-20261001/wave1/fits`.
- The four successful storage retries remain under
  `/mnt/scratch/weave151/tillage-direct-20261001-retry/fits`.
- Main run storage was approximately **3.3 TB** at the October 8 check.
- No jobs from this run were active at that check. Results had **not yet been
  archived**; archiving was deferred until the full run finished.

For earlier implementation, validation and recovery details, see
[the pilot report](direct_centered_pilot_2026-10-01.md) and
[the recovery and execution record](direct_centered_recovery_2026-10-01.md).

## Pending

- [ ] Review the nine failed processes and their diagnostics before deciding on
  reruns, model-setting changes, or exclusions.
- [ ] Review the seven completed but flagged fits, including the borderline
  R-hat result for 19051 and divergences in the smaller neighborhoods.
- [ ] Decide how to handle 29017 and 29187, whose inputs lack the 2016 reference
  year. No replacement reference year has been selected.
- [ ] Review and interpret the preliminary model results.
- [ ] Archive the run, retaining the exceptions and their diagnostic records.

## Subsequent notes

### October 8: tillage prediction adaptation

Added `scripts/model/Extended_county_predict_tillage.R` as a minimal adaptation
of `RiskModel-HPCC/src/Extended_county_predict.R`, retaining its field loop,
four predictive simulation calls, yield percentiles and median-relative CDFs.

The nine scenarios per field are High Til (0), Current (historical field mean
of `tillage_prop_01` over complete-case input rows), and Low Til (1), each at
July VPD 18, 20 and 22. Predictions use the annual tillage model's `nccpi3corn`
and fixed year factor 2016. Current follows the original script's field-average
scenario interpretation; it is not the field's 2016 observation specifically.
Scenario values are exported in original units alongside standardized inputs.

Validation: HPCC job `18680931` completed successfully using the existing 55099
annual/neighborhood fit and two focal fields. Checks passed for nine scenarios
per field, exact agreement with fitted-data predictor scaling, finite and ordered
yield quantiles, bounded and ordered CDF values, and the original summary
calculations against known draws. Full-county prediction runs have not been
launched.

This prediction work does not resolve or reclassify the nine fitting exceptions
listed above. Their review remains pending.

### October 8: full prediction run submitted

At the user's request, predictions are being generated for **all 736 completed
fits**, including the seven fits that failed the diagnostic screen. Only 29017
and 29187 are excluded because they failed before sampling. Including a fit in
this prediction run does not change its diagnostic classification.

- Prediction array: `18682393`, eight concurrent tasks.
- Final report: `18682394`, dependent on the array finishing.
- Run root: `/mnt/scratch/weave151/tillage-predictions-20261008`.
- Per-county output:
  `counties/<FIPS>/extended_predict_tillage_county_upside_downside_<FIPS>.csv`.
- `manifest.json` records the source fit, input checksum and diagnostic flags;
  `scripts/Extended_county_predict_tillage.R` is the hashed script snapshot.
- Each task uses four CPUs, 64 GB and a 24-hour time limit. It verifies input
  and script hashes and checks output field coverage, nine scenarios per field,
  scenario values, finite ordered quantiles, and bounded ordered CDF values.
- Each county gets a `status.json` with validation results and output checksum.
  Final `results.json`, `results.csv` and `needs-attention.json` summarize the run.

This is submission status, not a claim that all prediction files are complete.

### October 8: fieldwise prediction cancelled; batching introduced

At the user's request, cancelled prediction array `18682393` and report job
`18682394`. Existing outputs and the original deployed script snapshot remain
under `tillage-predictions-20261008`; no prediction outputs were deleted.

The initial fieldwise implementation repeated model preparation four times per
field. Observed progress in larger neighborhoods suggested some jobs would
exceed the 24-hour allocation. The revised script processes 32 fields per batch
(configurable with a fourth argument), sharing prediction setup across fields.
It retains all nine scenarios, all posterior draws, four simulation repetitions,
and the same percentile/CDF summaries. It does not refit or change the model.
Random-number ordering changes, so stochastic CSV values may differ.

Validation and controlled benchmarks are staged under
`/mnt/scratch/weave151/tillage-predict-batch-validation-20261008`:
integration job `18683079`, benchmark job `18683082`. The benchmark compares
eight fields using the original and batched versions, then a 32-field batch on
the same 17001 neighborhood fit. Full prediction relaunch is deferred while
correctness, runtime and memory are checked.

Correctness checks passed on the 55099 fit: job `18683079` tested two fields
together, and job `18683187` tested two one-field batches. Batched and separate
calls had matching conditional expected yields; scenario/scaling checks,
simulation counts, known-draw percentile/CDF checks and output ordering passed.
One completed original prediction CSV (17003) was preserved. Original task
status records now distinguish the eight cancelled starts from that completion.

Benchmark `18683082` completed successfully on the same node and 17001 fit:

| Prediction method | Fields | Prediction-loop seconds | Seconds per field |
| --- | ---: | ---: | ---: |
| Original fieldwise | 8 | 293.257 | 36.657 |
| One batch | 8 | 39.654 | 4.957 |
| One batch | 32 | 43.711 | 1.366 |

The same eight fields were about 7.4 times faster in a batch. The 32-field batch
had about 27 times the per-field throughput of the original eight-field test.
These timings exclude reading the model and input CSV; they are measurements
on one neighborhood, not a validated full-run ETA. The combined benchmark job
peaked at 14,167,128 KB RSS (about 13.5 GiB) and retained four simulation
repetitions. The full prediction array remains cancelled; no relaunch occurred.

### October 8: batched full prediction run launched

Following user authorization, launched array `18687770` for all **736 completed
fits**, including the seven diagnostically flagged fits. Only 29017 and 29187
remain excluded. The earlier cancelled run and its completed output are preserved.

- Root: `/mnt/scratch/weave151/tillage-predictions-batched-20261008`.
- Batch size: 32 fields; eight concurrent counties; four CPUs, 64 GB and a
  24-hour limit per county.
- The deployed R script was verified byte-for-byte against the benchmarked
  version. Every task verifies script and input hashes before prediction.
- Scenario definitions and four simulation repetitions are unchanged.
- CSVs: `counties/<FIPS>/extended_predict_tillage_county_upside_downside_<FIPS>.csv`.
- Per-county `status.json` records output validation, hashes and the source fit's
  diagnostic status. Inclusion does not override a failed fit diagnostic screen.
- Report job `18687771` writes `results.json`, `results.csv`, and
  `needs-attention.json` after the array finishes. No archive job is scheduled.

This records submission, not completion of all prediction files.

### October 8: preliminary paired posterior contrasts

Started a four-county pilot for 17001, 17003, 17025, and 17033, chosen to span
clearer and weaker preliminary predictive-median differences. These are selected
Illinois counties, not a representative sample of all counties. All four source
fits passed the diagnostic screen. The full prediction array continues separately.

Script: `scripts/model/Paired_tillage_contrasts.R`.
HPCC outputs: `/mnt/scratch/weave151/tillage-paired-pilot-20261008/<FIPS>/`.
The script uses all 10,000 posterior draws, all focal fields, and VPD 18/20/22.
High=0, Low=1, Current=each field's complete-case historical mean tillage.
It computes High-Low, High-Current, and Current-Low expected-yield contrasts;
these exclude residual harvest noise. Equal-field county averages are calculated
within each draw before intervals and probabilities. No area weights are used.
Year is held at 2016 for validation; the common year/field intercepts cancel
in these contrasts. Up to 200 matched draws are independently checked against
`posterior_epred` at low/middle/high soil values in every VPD scenario.

Percentages use the mean of field historical median yields as their denominator,
not the High Til counterfactual. Source yield units remain unverified: the
Lobell raster documentation calls the band `biomass` without a physical unit,
and the stage dataset catalog explicitly calls for unit confirmation. Do not
interpret native differences as bu/ac or directly multiply them by corn prices.

Initial submissions 18700971 and 18701054 failed before producing contrasts,
respectively during shell environment activation and lazy loading of rstan
classes after fit deserialization. The launcher now uses the established HPCC
conditional activation pattern; the script preloads rstan before `readRDS`.
Corrected submission **18701307 completed all four counties**, covering 3,870
focal fields and 10,000 draws per county. The independent expected-yield checks
agreed within 2e-12 source units. County tasks took approximately 0.5–2 minutes.
Hypothetical economic summaries completed in job 18701618. A local copy of
scripts, manifests, logs, CSVs and county posterior contrast draws is under
`../.out/tillage-paired-pilot-20261008/`.

High-minus-Low expected-yield differences, expressed as percentages of the
historical reference defined above (posterior median and 95% credible interval):

| County FIPS | VPD 18 | VPD 20 | VPD 22 | P(High > Low), VPD 22 |
| --- | --- | --- | --- | ---: |
| 17001 | 2.98% [2.51, 3.43] | 3.25% [2.84, 3.65] | 3.52% [3.13, 3.90] | 100% of draws |
| 17003 | 1.07% [-1.88, 4.18] | 1.38% [-1.12, 3.94] | 1.69% [-0.52, 3.93] | 93.27% |
| 17025 | 0.45% [0.09, 0.80] | 0.88% [0.56, 1.20] | 1.31% [1.01, 1.61] | 100% of draws |
| 17033 | 0.26% [-0.09, 0.60] | 0.61% [0.29, 0.92] | 0.95% [0.64, 1.25] | 100% of draws |

All four posterior medians favor High Til, but 17003's intervals include zero
at every VPD level, as does 17033 at VPD 18. The magnitude varies substantially.
These equal-field mean paired contrasts differ in estimand and denominator
from earlier field-median differences of predictive medians. They are model
associations under the fitted specification, not proof of a causal tillage effect.
The CSVs also contain High-Current and Current-Low comparisons.

**Hypothetical economics, not a verified yield-unit conversion:** scale the
historical reference to 200 bu/ac, fix corn at $4.50/bu, and charge High Til
$35/ac more than Low Til. In the VPD 22 scenario:

| County | High-minus-Low bu/ac, median | High-minus-Low net $/ac, median [95% CrI] | P(High more profitable) |
| --- | ---: | --- | ---: |
| 17001 | 7.03 | -3.36 [-6.81, 0.10] | 2.85% |
| 17003 | 3.38 | -19.77 [-39.70, 0.35] | 2.76% |
| 17025 | 2.62 | -23.22 [-25.95, -20.47] | 0 of 10,000 draws |
| 17033 | 1.90 | -26.44 [-29.20, -23.72] | 0 of 10,000 draws |

`hypothetical_economics.csv` includes all three VPD scenarios and incremental
costs of $20, $35, and $50/ac. The price, reference yield, and costs are fixed
illustrative assumptions, not observed county budgets; uncertainty in them is
not propagated. This supports exploring whether extra tillage pays under those
assumptions, while actual economic conclusions await verified yield units,
appropriate management costs, and broader county coverage.
