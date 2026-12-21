# Direct centered production pilot — October 1, 2026

The production child pipeline now selects uninterrupted centered CmdStan sampling,
with four chains, 1,000 warmup iterations and 2,500 retained iterations per chain.
The fitted likelihood, numeric priors and original-scale prediction interface are
preserved. Historical diagnostic profiles explicitly select the old checkpointed
sampler, and the production controller uses a new output root and state file.

## Focal-county results

These fits use fixed year effects and the `within_between` tillage specification.
Diagnostics cover every saved parameter and log density, including field effects.

| County | Field-years | Fields | Maximum R-hat | Minimum bulk ESS | Minimum tail ESS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 18067 | 7,512 | 787 | 1.002919 | 2,188 | 3,849 |
| 29127 | 4,603 | 685 | 1.002960 | 2,148 | 3,986 |
| 18023 | 11,092 | 1,135 | 1.003533 | 2,186 | 3,644 |
| 17001 | 12,257 | 1,676 | 1.004044 | 2,124 | 3,982 |

All four have zero divergences, zero maximum-treedepth hits, finite R-hat values
below 1.01 and minimum chain E-BFMI above 0.57. Every fit passes the diagnostic
screen. This demonstrates improved mixing for these county models; it does not
establish Gaussian likelihood adequacy or statewide convergence.

The original Stan code and every original-data Stan input for 18067 exactly
match the September 24 reference. The exported `brmsfit` retains original-scale
data and intercepts. Predictions were checked against the sampled design and
field effects at selected draws/observations; maximum
absolute discrepancies are below 1.4e-12 source response units.

## Neighborhood check

The full-neighborhood `annual` specification for 29127 also passes using the
production Slurm wrapper (job `18209425`). It contains 43,533 field-years and
6,523 fields. Across 13,069 parameters/log densities, maximum R-hat is 1.003800,
minimum bulk ESS is 1,465, and minimum tail ESS is 2,778. All chains have zero
divergences and treedepth-limit hits; minimum E-BFMI is 0.606. The prediction
compatibility check has maximum error below 7e-13 source response units.

This checks the default production scope/model separately from the four focal
within/between pilots. Sampling took about 16.5 minutes on four CPUs; the full
job completed with exit code 0 in 25 minutes 26 seconds. Peak RSS was 13,931,308 KB.
Production pipeline, controller and wrapper now request 32 GB to allow headroom
for complete-draw diagnostics and brms export.

## Implementation and verification

- `scripts/model/direct_centered_fit.R` generates the original Stan model first,
  translates response/intercept, initializes dispersed chains, samples directly,
  exports brms-compatible fits, and writes all-parameter/sampler diagnostics.
- `scripts/model/Neighborhood_fit_chkptstanr.R` accepts a 21st positional argument
  selecting the sampler. Omitted arguments preserve old callers' behavior.
- The ETL child pipeline selects `direct_centered` and a fresh output root.
- The controller excludes existing direct outputs from automatic retries, since
  direct chains cannot resume. A new root is required for a fresh sampling run.
- Transformation/unsupported-design tests pass. Five controller tests pass,
  including direct-run retry prevention with legacy resume behavior retained.
- Production YAML renders exactly 21 arguments, including the empty `stop_after`
  position. R parsing and Slurm shell syntax checks pass.

Initial submissions `18209253`–`18209256` failed before sampling because of a
Gaussian-family namespace error, which was corrected. Sampling jobs
`18209284`–`18209287` finished all chains but then hit an export prediction-check
array-subsetting error. The fix uses ordinary matrices and explicit row-wise
intercept addition. Jobs `18209421`–`18209424` re-exported those completed CSVs;
the four focal fits were not resampled. Both errors are fixed in production code.

## Files and deployment

HPCC run root:
`/mnt/scratch/weave151/crop-datalake/model-experiments/20261001-production-direct-pilot`

- Focal fits: `attempt2/focal_within_between/<FIPS>/`
- Pooled fit: `production_neighborhood_annual/29127/`
- Final deployable scripts and child YAML: `production_scripts/`
- Full focal metrics: `focal-comparison.csv` and `focal-comparison.json`
- Slurm IDs and source/input hashes: `run.json`

Local preservation destination:
`D:/data/model-experiments/20261001-production-direct-pilot`

Both archives and all 168 manifest-listed files have been SHA256-verified after
extraction: 8,581,919,055 bytes in total. `copy-verification.json` records the
combined result; `focal-copy-verification.json` and
`remaining-copy-verification.json` record the two phases. The preserved files
include fitted brms objects, complete chain CSVs, diagnostics, designs, inputs,
initial values, generated Stan code, source snapshots and logs. Scoped working-
tree patches and this report are also saved locally alongside the run.

The changes are local working-tree edits in `landcore-etl-pipelines` and `etl`,
with a staged HPCC snapshot used for the pilot. Controller bootstrap fetches Git
refs; it does not deploy uncommitted edits. Use the documented standalone wrapper
with the staged script directory, or deploy the updated controller/pipeline/R
files together before running through the controller.

Old August scratch fit and input directories now contain no files. The pilot
uses the September 17 local neighborhood input copies for 18067 and 29127,
which include the other two focal counties. Restore or rebuild the complete
county-input collection before attempting a statewide wave.
