# Neighborhood fitting

The production child pipeline uses `sampling_mode=direct_centered`, four chains,
1,000 warmup iterations and 2,500 retained iterations per chain. The new default
output root is `/mnt/scratch/weave151/fits/tillage_prop_01_direct_centered`.
Production jobs request 32 GB: the 6,523-field neighborhood pilot used about
14 GB at peak while constructing complete-draw diagnostics and brms outputs.
Model terms remain independently selectable: `annual`, `within_between`, or
`within_between_vpd`; data scope is `neighborhood` or `focal`.

`Neighborhood_fit_chkptstanr.R` retains its positional interface. Its optional
21st argument selects `direct_centered` or `checkpointed`. Omitting that argument
retains the legacy checkpointed behavior for existing scripts. Historical
controller diagnostic profiles explicitly request `checkpointed`.

Direct sampling follows the successful September 24 county-18067 experiment:

- Generate the Stan model, design and priors from original-scale input first.
- Subtract the mean response and translate the intercept prior by the same value.
  Preserve every other numerical prior, including response-dependent SD priors.
- Initialize coefficients from lightly stabilized least squares and field effects
  from shrunk residual means, with dispersed starts across chains.
- Run uninterrupted CmdStan sampling, saving warmup and posterior CSVs.
- Restore `b_Intercept` to original units and export a `brmsfit` usable by
  `posterior_epred` and existing downstream prediction code.

The helper verifies response/prior translation and compares exported `brms`
predictions against the sampled design and field effects. The brms CSV import and
parameter renaming use internal brms functions; package versions are recorded,
and this compatibility check must pass after upgrades.

Direct mode currently supports fixed-year or linear-trend specifications with
one field random intercept. Random-year variants must use `checkpointed` until
their initialization is implemented and validated. Direct mode requires fresh
outputs and rejects `reset`/`stop_after`; a Slurm timeout cannot resume its chains.
Use a new fit root for retries. The wall-clock arguments only govern checkpointed
mode; direct jobs need a sufficient Slurm allocation for a complete fit.

For a standalone HPCC run, stage these R scripts and the wrapper together:

```bash
export MODEL_SCRIPT_DIR=/path/to/staged/scripts/model
sbatch --output=/path/to/logs/fit-%j.log \
  "$MODEL_SCRIPT_DIR/fit_neighborhood_direct.sbatch" \
  /path/to/county_data.csv /path/to/fresh/fit_root 18067 focal within_between
```

The existing ETL child pipeline passes the same arguments through `exec_script`.
The controller default points to a separate state file and output root. Deploy
both R scripts and the updated YAML together before using that controller; its
bootstrap fetches Git refs and does not deploy uncommitted workstation edits.

Completion and convergence are separate. `process complete.` means outputs were
written. Inspect `diagnostics.json`, `all_parameter_summary.csv` and
`sampler_diagnostics.csv` under `run/chkpt`. The diagnostic screen requires every
R-hat finite and below 1.01, bulk/tail ESS at least 100 per chain, no divergences
or treedepth-limit hits, and E-BFMI above 0.3. Review model adequacy separately.

Generated Stan code, original design, centered inputs, initial values and package
versions are saved alongside outputs. Copy and hash-verify completed results to
durable storage: scratch directory names can survive after their contents vanish.

Run the small transformation/guard test with:

```bash
Rscript tests/test_direct_centered_fit.R
```

## Tillage scenario predictions

`Extended_county_predict_tillage.R` is a minimal adaptation of
`RiskModel-HPCC/src/Extended_county_predict.R`. Scenario construction, four
`posterior_predict()` repetitions, percentile levels, and historical-median CDF
calculations are retained. Prediction now groups fields into batches to avoid
repeating brms setup for every field.

```bash
Rscript scripts/model/Extended_county_predict_tillage.R \
  /path/to/county_data.csv /path/to/output_model 55099 32
```

Supply the full original neighborhood input and its matching **annual tillage,
fixed-year** brms fit. Scaling uses the same complete-case neighborhood rows as
the fit; predictions are generated for the requested focal county's fields.
The script uses the fitted field effects and predicts for `year_factor = 2016`.
It is not intended for the experimental within/between variants.

Each field has nine scenarios: High Til (proportion 0), Current (the field's
historical mean proportion over its complete-case input rows), and Low Til
(proportion 1), crossed with July VPD 18, 20, and 22. Soil uses `nccpi3corn`.
Current is a field average, not specifically its 2016 observed value.

The optional fourth argument is the number of fields per batch (default 32).
Each batch has nine scenario rows per field and still uses four full-posterior
prediction calls: 40,000 predictive samples per scenario for the production
fits. Only the summarized results are retained between batches. Batch size
controls memory use and setup overhead; `1` gives fieldwise execution. Changing
batch size changes random-number ordering, so Monte Carlo summaries need not
be byte-identical even though the predictive distribution is unchanged.

Output in the working directory:
`extended_predict_tillage_county_upside_downside_<FIPS>.csv`.
The original `PPD_*` predictive yield quantiles and `PMY_CDF_*` probabilities
are retained. `tillage_prop_01` and `vpdmax_7` contain standardized model inputs;
the added `tillage_prop_01_raw` and `vpdmax_7_raw` columns record scenario values
in their original units. The prediction seed is 1234. Four prediction calls
provide repeated predictive simulations from the fitted posterior, not new
independent parameter draws.

To inspect the adaptation, from the repository root:

```bash
git diff --no-index ../RiskModel-HPCC/src/Extended_county_predict.R \
  scripts/model/Extended_county_predict_tillage.R
```

The integration check uses an existing fit and limits execution to two fields
without changing the production script. It checks that batching gives the same
conditional expected yields as separate field calls and uses four calls total,
alongside the scenario, scaling, quantile and CDF checks:

```bash
Rscript tests/test_extended_county_predict_tillage.R \
  scripts/model/Extended_county_predict_tillage.R \
  /path/to/county_data.csv /path/to/output_model 55099
```

### Paired expected-yield differences

`Paired_tillage_contrasts.R` computes High minus Low, High minus Current, and
Current minus Low using matched posterior draws at July VPD 18, 20, and 22.
It is separate from the predictive percentile script and does not refit models.

```bash
Rscript scripts/model/Paired_tillage_contrasts.R \
  /path/to/county_data.csv /path/to/output_model 17001 /path/to/results
```

For the annual Gaussian identity model, the contrast follows directly from the
tillage coefficient and its soil/VPD interactions. Year and field intercepts
cancel. The script verifies input scaling against the saved fit and checks the
formula against `posterior_epred` for three soil positions, all VPD scenarios,
and up to 200 matched draws, including Current. It uses every saved draw for
the analysis and averages fields within each draw before computing intervals.

Outputs include county contrasts, field High-minus-Low contrasts, county draw
vectors, and validation metadata. County weights are equal per field, not area.
Percentages divide the county contrast by the mean of field historical median
yields; they are not percentages of counterfactual High Til expected yields.
Source yield units remain unverified, so these outputs do not assert bu/ac or
dollar conversions. Credible intervals describe model uncertainty, not causal
identification or the variation in an individual future harvest.
