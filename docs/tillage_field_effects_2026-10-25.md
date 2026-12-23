# Matched-cohort tillage field-effect comparison, October 25, 2026

The user requested both a within/between model and a field fixed-effects model
to investigate whether the original field random intercept obscures the tillage
association. Run both specifications separately for annual, T1, T3, T5 and T8:
**ten new fits**. Original October 23 fits remain the comparison baseline.

## Controlled inputs

- Exactly the same 900 fields and 2,798 field-years, 2013-2016, as the October 23
  nine-state pilot. No resampling, additional filtering or county expansion.
- Preserve the original continuous annual share and inclusive T1/T3/T5/T8 sums.
  This comparison isolates the field-effect specification; it does not construct
  binary adoption histories or estimate effects by years since adoption.
- User-confirmed raster coding: **1 = low till; 0 = high till**.
- Cohort SHA256: `a940236c5b778fe40a00b2859c3f7be50e36f6731286b2e2bb3ef08e23886490`.
- Field-year key SHA256: `54df42c6df7cb35fbfef77f183447b51b9dcf2a0c9a65a66a1e293776af45916`.
- July VPD, NCCPI, both original exposure interactions, and fixed year effects
  with reference 2016 are retained where identifiable.

## Specifications

Let X be the original globally standardized design: exposure, NCCPI, July VPD,
exposure times VPD, exposure times NCCPI, and the three non-reference year
indicators. Scaling is computed once per exposure on the unchanged cohort, as
in the original model. Components are not standardized again after splitting.

**Within/between:** split every time-varying column of X into its field mean
and deviation from that mean, and retain the field random intercept. Splitting
the complete interaction products avoids inadvertently mixing within and
between interaction associations. Field means of year indicators account for
unbalanced observation patterns. NCCPI is field-constant and has only a between
component. The implementation checks rank and drops redundant year-mean columns
only if necessary; none were redundant in the actual pilot designs.

**Field fixed effects:** use unrestricted, unpenalized field intercepts. Remove
them exactly with orthonormal within-field Helmert contrasts, giving N-G = 1,898
independent Gaussian contrasts and seven identifiable slopes. This is the
Gaussian likelihood after integrating flat-prior field intercepts, rather than
treating all N demeaned rows as independent. The NCCPI main effect is absorbed;
the exposure-by-NCCPI interaction remains identifiable and is retained. The
original-scale residual sum of squares is checked against the full field-
intercept representation. This fit is exported as a CmdStan object and design,
not as a brms object.

Both specifications use the original slope-prior rules: exposure Normal(26*SD,
26*SD), VPD Normal(-20*SD,20*SD), and, where identifiable, NCCPI
Normal(1150*SD,1150*SD). Interaction and year slopes retain flat priors. The
within/between model applies the same slope-prior rule to the corresponding
within and between main coefficients and retains the original brms intercept
and field-SD prior rules. The field-fixed model removes those intercept and
field-SD priors and uses flat field intercepts; it preserves the original sigma
prior parsed from each baseline model's actual generated Stan code.

Four chains, 1,000 warmup and 2,500 retained draws per chain, seed 1234,
adapt_delta 0.90, max treedepth 10. Two model tasks may run concurrently, each
with four CPUs, 16 GB and a one-hour limit.

All-parameter diagnostics require finite R-hat < 1.01, bulk and tail ESS >= 400,
zero divergences and treedepth hits, and E-BFMI > 0.3. Within/between brms exports
also receive the established original-scale prediction compatibility check.

## Validation and execution

The R design checks verify full-product interaction decomposition, agreement of
contrast coefficients and residual sums of squares with explicit field dummy
regression, correct residual degrees of freedom, invariance to arbitrary
permanent field-yield shifts, and duplicate rejection. All five actual cohort
designs passed rank and contrast checks. Two Python report tests verify that
within/between coefficients and units remain distinct and that mismatched
cohorts or failed status records cannot be reported as passing.

- HPCC root: `/mnt/scratch/weave151/tillage-field-effects-20261025`.
- Fit array: **19841379**, indices 0-9 interleave within/between and fixed
  effects for annual, T1, T3, T5 and T8.
- Compute-node runtime check: **19841360**; the fit array requires its successful
  completion through an `afterok` dependency. It completed successfully on
  `skl-096`, including package loading and the field-effect design tests.
- Dependent report: **19841380**, after all fit tasks end, including failures.
- Local state and collected results:
  `C:/Joe Local Only/College/Research/.out/tillage-field-effects-20261025`.
- `comparison_manifest.json` hashes code and the cohort. Source baseline
  summaries, Stan code and effect estimates are preserved under `baseline/`.
- A hidden local watcher polls the two jobs, records status, and, after both
  finish, downloads and verifies the archive and every extracted file.
- Reports: `models.csv`, `tillage_effects.csv`, `main_effects.csv`,
  `results.json` and `comparison.md`. Completion and convergence remain separate.

R library order is the existing `brms_cmdstanr_env/lib/R/library`, then the
user-supplied `/mnt/research/Viens_AgroEco_Lab/RLib4.3.3`, then module defaults.
This retains brms 2.23.0, cmdstanr 0.9.0 and posterior 1.7.0 while making
backports available on compute nodes. Each fit records actual library paths,
package versions and session information. No shared library was modified.

Two preliminary arrays stopped before sampling: shell environment activation
required the established guarded-source pattern, and the compute-node module
required the additional R library. Their remaining tasks were cancelled.
Original submission receipts and corrections are retained under `attempts/`.

Code: `field_effect_design.R`, `field_fixed_contrasts.stan`,
`fit_tillage_field_effects.R`, `fit_tillage_field_effects.sbatch`, and
`summarize_tillage_field_effects.py` under `scripts/model/`.

The between coefficient remains an observational comparison of different fields.
The within coefficient uses changes observed during only four outcome years.
Neither convergence nor a sign change establishes a causal low-till benefit.

## Completed results

All ten fits completed and passed the prescribed convergence checks. Maximum
all-parameter R-hat was 1.00489, minimum bulk ESS 2,008.98, and minimum tail ESS
3,387.79, with zero divergences or treedepth hits. All original-scale export or
residual-equivalence checks passed. The two approaches give nearly identical
within-field estimates.

Main coefficients below are per the original exposure SD, conditional on mean
July VPD and NCCPI. Brackets are 95% posterior credible intervals. The same
global scale is used for within and between components; these are not
coefficients per one within-field SD or percentage yield changes.

| Exposure | Within/between: within | Within/between: between | Field fixed effects |
| --- | --- | --- | --- |
| Annual | -18.92 [-33.52, -4.30] | -2.83 [-16.79, 11.07] | -19.11 [-33.46, -4.68] |
| T1 | -35.95 [-58.42, -12.54] | -4.34 [-19.64, 11.38] | -36.10 [-59.04, -12.92] |
| T3 | 8.09 [-33.13, 48.99] | -7.46 [-23.63, 9.06] | 8.21 [-32.53, 48.87] |
| T5 | -38.33 [-96.56, 20.32] | -11.93 [-28.35, 4.65] | -38.58 [-97.91, 19.84] |
| T8 | -139.54 [-218.23, -59.46] | -13.66 [-30.05, 2.77] | -139.71 [-220.65, -59.24] |

Annual, T1 and T8 within-field main coefficients have intervals entirely below
zero. T3 and T5 within-field intervals span zero; every between-field main
coefficient's interval spans zero. Separating field baselines did not reveal a
positive T5/T8 association in this cohort. T8 has very little within-field
variation relative to its global SD, so its coefficient magnitude should not be
compared naively with the annual coefficient as a duration-response curve.

The [full comparison](../../.out/tillage-field-effects-20261025/comparison.md)
includes the original random-intercept baseline. That folder also contains
machine-readable CSV/JSON reports and automatic archive-collection state.

The 2,807,236,871-byte full archive was downloaded and all **280 artifacts**
were checksum-verified at 2026-10-25 12:01:52 UTC (08:01:52 Eastern).
The [verification receipt](../../.out/tillage-field-effects-20261025/complete.json)
records archive SHA256
`2c9d8ec59e76201bfcf7438a524f7d152eed91e55122dcd30b198fa9e02f5d95`.
