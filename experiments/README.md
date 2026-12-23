# Running experiments

## Identity and storage

The experiment README defines its purpose and lists its models. One experiment
can have many models and many runs. Start a new experiment when the purpose
changes. For example, [tillage EXP-001](tillage/EXP-001/README.md) establishes
a baseline for later experiments.

- GitHub holds `experiments/<topic>/EXP-NNN/` and its run records. Topic
  defaults live in `experiments/<topic>/README.md`. Document overrides in the
  experiment README and configuration.
- Use a fresh HPCC workspace at
  `/mnt/scratch/weave151/experiments/<topic>/EXP-NNN/<run-id>/`.
- Google Drive holds original sources and finalized outputs. Use a unique
  run folder, for example `tillage/EXP-001/2026-12-21-run01/`.

## Before submission

1. Specify the comparison, model IDs, data references, seeds, evaluation
   criteria and output destination. All stages read the same `config.yaml`.
2. Reference a version-controlled environment creation script for each
   language used, including R and Python. Pin dependencies in the script or
   its referenced lockfile. Test locally and on the test HPCC if configured.
3. Commit and push the scripts, helpers, configuration, environment definitions
   and Slurm files to GitHub before running. Stage a clean checkout of that
   exact commit. Check `git status --short` and record the repository URL and
   full `git rev-parse HEAD` in the run manifest. Commit changes before
   rerunning. The commit replaces a separate code archive.
4. Save the resolved configuration and any runtime arguments with the run.
   Reference the committed setup and Slurm scripts for declared settings.
   Capture actual job IDs, attempts and logs as the work runs.

## Source data

Reference each original Drive directory or archive by path and checksum.
Record the hash algorithm. For an archive, hash the file. For a directory,
save a sorted list of relative data paths and file checksums and hash that
list. Exclude documentation and the manifest itself. Check for changed,
missing or extra files on reuse. A checksum detects changes but cannot
restore overwritten data. Preserve referenced versions when refreshing sources.

Use the YAML entries in `landcore-data-catalog/datasets/` for dataset
definitions, units, join keys, lineage and unresolved questions. Add or
reconcile missing entries during discovery. Reference the dataset IDs in
the experiment config. Pin the catalog Git commit alongside the experiment
commit before submission. Record resolved paths, archive members, checksums
and any local transformations in the run manifest. Validate the actual
columns and units against the selected representation at stage 02.
Source-side READMEs can link to the catalog.

Treat a shared `model_input` like any other Drive source. Reference its path
and checksum in each consuming run and link its creation script at the
producing commit. Reuse saved splits for direct comparisons across runs.

## Standard stages

This is the implementation plan for each experiment. The scripts and scheduler below are planned.

| Script | Responsibility |
| --- | --- |
| `00-stage-data.py` | Stage Drive sources with rclone and verify paths and checksums against the input manifest. |
| `01-create-model-input.py` | Join sources, derive variables and save model input, field splits and `tasks.csv`. |
| `02-validate-model-input.py` | Report each source by group and check join coverage, duplicates, missingness, units, distributions and fold separation. |
| `03-model.py` | Fit one model per task and save the fit and diagnostics. |
| `04-validate-model.py` | Check fit completeness, coefficients, convergence and model-specific diagnostics. |
| `05-predict.py` | Predict training and test observations. Keep scenario outputs separate. |
| `06-validate-predictions.py` | Check expected keys, coverage, duplicates, finite values, distributions and applicable bounds. |
| `07-compare-models.py` | Compare models on common observations within each split. Report fold and overall metrics, warnings and conclusions. |
| `08-archive.py` | Package finalized artifacts, upload to the run's Drive folder and verify sizes and checksums. |

Keep scientific logic in `EXP-NNN/`. Python stages may invoke R or Stan.
As routines become reusable, put them in `experiments/common/` under
`config.py`, `validation.py`, `manifest.py`, `slurm.py` and `drive.py`.

## Validation and comparison

- Stage 02 covers every input and the combined model input. Report totals
  and meaningful groups defined by the topic or experiment. Show row and
  distinct-key counts, missingness, duplicates, unmatched joins and losses
  after each filter. Explain differences in coverage across sources.
- Include a seed check for randomized steps. Record the seed and verify
  that repeating split generation reproduces the saved assignments.
- Report RMSE and MAE separately for training and test data, by model and
  fold and overall. Keep comparisons paired on the same observations.
- Use AIC and BIC where likelihoods are comparable on the same response
  and sample. For mixed models with different fixed effects, use maximum
  likelihood for this comparison. For Bayesian fits report R-hat, bulk and
  tail ESS, divergences and tree-depth hits as applicable.
- Interpret prediction, model fit and diagnostics together against the
  research question. No single metric determines a winner. Additional
  sensitivity reports are optional.

## Scheduling and recovery

Run `schedule.py` from the staged experiment directory. The planned commands
accept a shared `--run-id` so status and retries refer to the same execution.

| Command | Action |
| --- | --- |
| `python schedule.py --dry-run --run-id <run-id>` | Preview inputs, resources, tasks and dependencies without submitting. |
| `python schedule.py --submit --run-id <run-id>` | Submit stages and record job IDs, dependencies and resources. |
| `python schedule.py --status --run-id <run-id>` | Show job states and validation outcomes. |
| `python schedule.py --resume --run-id <run-id>` | Continue from verified outputs, skipping completed and active tasks. |
| `python schedule.py --retry-failed --run-id <run-id>` | Retry failed tasks and reconnect their downstream stages. |

Run 00 through 02 in order. Submit 03 through 06 as Slurm arrays with
matching task IDs and no explicit concurrency cap. Each worker accepts
`--task-id`, for example `python 03-model.py --task-id 5`. Give each task
its own output path and retain logs for each attempt.

Each validation stage writes a machine-readable record with the run, stage,
task if applicable, checks, counts, status and reasons. PASS continues.
WARN continues and appears in the final report. FAIL exits nonzero and
blocks dependent work. Independent tasks can finish. Run 07 only after all
required predictions pass or warn, then run 08 after comparison succeeds.
Use a new run ID if code, sources or parameters change.

## Final run folder on Drive

```text
manifest.json
config.yaml
input/          sources.csv, attrition.csv, population.parquet, tasks.csv
fits/
predictions/
validation/     input_validation.json, model_validation.csv, prediction_validation.csv
results/        coefficients.csv, metrics.csv, model_comparison.csv, report.pdf
logs/
```

Include field and fold assignments in the population file where applicable.
Identify results by run, model, fold and split where relevant. Record artifact
paths, sizes and checksums in the manifest. Verify uploaded files against
scratch before cleanup. Keep credentials and raw data out of Git.

## Run record and conclusions

Use `EXP-NNN/runs/<run-id>.md` for a short record. Link the manifest and
reports rather than copying their contents.

```markdown
# EXP-NNN / YYYY-MM-DD-runNN

- Date, operator, status and changes since the previous run
- GitHub commit, environment creation scripts and configuration
- Drive run folder, source manifest, validation report and upload verification
- Findings, limitations and next step
```

Update `EXP-NNN/RESULTS.md` with the hypothesis, data used, findings,
comparison with the baseline, limitations, decision and next experiment.
Cite supporting run IDs and retain negative or inconclusive results.
Commit the record and conclusions after the run.
