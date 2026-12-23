# October 1 input recovery and broader run

The full county input collection is being recovered from the user's Google Drive
backup, accessed on HPCC through `rclone` remote `gdrive:`. The old scratch input
directories contained no county CSVs. Do not confuse empty directories with
preserved datasets.

## Recovery source

- Archive: `gdrive:/Data/ETL/landcore_staging_csvs_20260802.zip`
- Size: 3,265,814,518 bytes.
- SHA256: `32e2ed4e280da8e6eefc71e43378b4011d497e9afdcd2c342c31e931dfebc955`
- The archive checksum was verified against its adjacent `.sha256` file.
- Required source files: `lobell_corn_yanroy_field_year.csv`,
  `lobell_tillage_field_year.csv`, `vpdmax_field_year.csv`,
  `tile_field_nccpi_weighted.csv`, and `yanroy_tile_field_fips.csv`.

Load `rclone/1.63.1-amd64` in a login shell on HPCC before accessing this remote.
The archive and extracted inputs are preserved in persistent research storage.

## Deployment and execution

Persistent root:
`/mnt/research/Viens_AgroEco_Lab/projects/tillage-direct-20261001`

The root contains a hash-verified snapshot of the tested fitting scripts,
pipeline definition and controller changes. Execution uses the standalone Slurm
wrapper from this snapshot; it does not use the old controller's Git bootstrap,
which would fetch versions lacking the local changes.

Recovery job `18212740` runs `recovery/recover.py`. It uses the existing
`build_tillage_model_input.py`, the repository's county adjacency file, years
2005–2016, and `--include-tillage-prop-01`. Outputs go to
`county_model_input_v2`, with a manifest alongside it and the preserved join
database in `recovery/join.sqlite3`.

Before any broader fit can start, both rebuilt reference CSVs (18067 and 29127)
must be byte-identical to the preserved pilot inputs. The outcome is recorded in
`recovery/recovery-verification.json`. A mismatch fails the recovery job and
prevents the dependent jobs from running.

Wave preparation job `18212761` depends on successful recovery and rechecks the
deployment hashes. Fit array `18212762` depends on successful preparation:

- 12 full-neighborhood annual-model fits, fixed year effects.
- County 18067 plus 11 evenly spaced ranks by row count among neighborhoods
  with 5,000–100,000 rows; the already completed 29127 pilot is excluded.
- Four concurrent jobs, each with four CPUs, 64 GB and four hours. The larger
  memory request provides room to assess broader neighborhood sizes.
- Four chains, 1,000 warmup and 2,500 retained iterations per chain, seed 1234,
  `adapt_delta=0.90`, direct centered sampling.
- Each task verifies its input hash and fails its Slurm task if the completed
  fit fails the all-parameter diagnostic screen.

Exact selected counties and input hashes will be written to `wave1/plan.json`.
Results live under `wave1/fits/<FIPS>`. Logs are `wave1/fit-18212762_<index>.log`.
Report job `18212864` runs after the array ends, including failed tasks, and
writes `wave1/results.json`, `results.csv`, and `slurm-accounting.txt`. A passing
row requires the convergence screen, completion status and saved model output.
The complete county collection is being restored, but only this first broader
wave is queued; remaining counties require review of its diagnostics, memory,
runtime and storage use before submission.

Local deployment archive and operational scripts:
`D:/data/model-experiments/20261001-production-deployment`.
The 3.27 GB upstream ZIP is also copied there and SHA256-verified independently;
`archive-verification.json` records the result.

## Current checkpoint

Recovery completed: all 738 county inputs were rebuilt and both references
matched byte-for-byte. Eight of the twelve neighborhood fits passed, with
maximum R-hat 1.002874–1.004717, zero divergences and zero treedepth-limit hits.
The remaining four encountered output I/O failures; county 19011 explicitly
reported `Disk quota exceeded`.

The actual limit was the lab research group quota: 110 GB used against a
100 GB soft / 110 GB hard limit. Personal scratch had approximately 245 GB
charged against a 51,200 GB quota. Filesystem-wide free space from `df` did
not reveal the group limit. Check it with:

```sh
/usr/lpp/mmfs/bin/mmlsquota -g Viens_AgroEco_Lab --block-size G ufs18
/usr/lpp/mmfs/bin/mmlsquota -u weave151 --block-size G gs21
```

## Storage repair and four-county retry

Retry root: `/mnt/scratch/weave151/tillage-direct-20261001-retry`.
Array `18226569` reruns 19183, 46057, 27165 and 19011 with the same verified
code, inputs and sampling settings, writing all outputs and logs to scratch.
Report job `18226571` combines those results with the eight successful original
fits into `combined-results.json` and `combined-results.csv` in the retry root.

Cleanup is limited to verified copies:

- Deleted two duplicate October pilot TAR archives from personal scratch after
  checking their SHA256 against independently reverified copies on D:. This
  freed 6,613,864,063 bytes; extracted pilot results remain intact.
- Relocated the recovery ZIP to scratch after verifying its checksum, retaining
  a symlink at its original research path.
- Job `18226504` relocates the join database and five extracted source CSVs to
  scratch, verifies each copied file, then leaves original-path symlinks.
- Job `18226700` similarly preserves the four failed attempts in scratch before
  replacing their original directories with symlinks. Successful fit directories
  and all 738 county input CSVs remain in research storage.

The retry root records `cleanup-manifest.json`, `relocation-manifest.json`, and
`failed-attempt-relocation.json` with file hashes and destinations. No shared
lab scratch datasets were selected for deletion. Scratch fit outputs still need
archiving after completion; use job state and diagnostics to establish success.

Both relocation jobs completed successfully. Together with the recovery ZIP,
13,562,688,918 bytes were relocated out of research storage with verified copies
and original-path symlinks. All four retry tasks were confirmed running.

## Full 738-county run and archive timing

The user requested deferring result archiving until all 738 counties finish.
No intermediate archive job is scheduled.

Full-run root: `/mnt/scratch/weave151/tillage-direct-20261001-all-counties`.
Array `18232025` queues the remaining 726 neighborhoods, reusing the twelve
first-wave fits. It runs at most eight fits concurrently, with four CPUs, 64 GB
and four hours per task. The same verified annual/neighborhood model and sampling
settings apply; the largest input has 164,221 rows.

Preparation job `18232024` depends on successful completion of retry array
`18226569`. It hashes all 738 inputs and verifies completion and convergence for
the twelve reusable fits before releasing the full array. Each new fit verifies
its input and model-code hashes again. Failed diagnostics produce a failed task,
not a successful completion claim.

Report job `18232026` runs after the full array and writes `results.json`,
`results.csv`, and `needs-attention.json` across all 738 counties. Failures need
review and resolution before calling the full run successful. Scratch outputs
remain in place until the requested end-of-run archive.
