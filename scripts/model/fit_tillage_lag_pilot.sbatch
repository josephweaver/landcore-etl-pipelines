#!/usr/bin/env bash
#SBATCH --partition=general-short
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --time=01:00:00
#SBATCH --array=0-4%2
set -euo pipefail
pilot_root="${1:?Supply the staged pilot root}"
if ! source /mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/activate.sh; then
  echo 'R environment activation failed' >&2
  exit 1
fi
module is-loaded R/4.3.2-gfbf-2023a
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MAKEFLAGS=-j4
export PILOT_ROOT="$pilot_root"
variant="$(python3 - <<'PY'
import hashlib, json, os
from pathlib import Path
root = Path(os.environ['PILOT_ROOT'])
manifest = json.loads((root / 'inputs/sample_manifest.json').read_text())
variant = manifest['variants'][int(os.environ['SLURM_ARRAY_TASK_ID'])]
path = root / 'inputs' / variant['input_csv']
assert hashlib.sha256(path.read_bytes()).hexdigest() == variant['sha256'], path
code = json.loads((root / 'code_manifest.json').read_text())
for name, expected in code.items():
    assert hashlib.sha256((root / 'scripts' / name).read_bytes()).hexdigest() == expected, name
print(variant['label'])
PY
)"
fit_dir="$pilot_root/fits/$variant"
mkdir -p "$fit_dir"
Rscript "$pilot_root/scripts/Neighborhood_fit_chkptstanr.R" \
  "$pilot_root/inputs/model_input_${variant}.csv" "$fit_dir/run/chkpt" \
  "$fit_dir/output_model" "$fit_dir/fit_summary.json" \
  1000 2500 250 4 1234 "" 0 3600 300 annual 2016 fixed 2005 neighborhood "" 0.90 direct_centered
python3 - "$fit_dir" <<'PY'
import json, os, sys
from pathlib import Path
root = Path(sys.argv[1])
diagnostics = json.loads((root / 'run/chkpt/diagnostics.json').read_text())
summary = json.loads((root / 'fit_summary.json').read_text())
assert summary['status'] == 'process complete.', summary['status']
manifest = json.loads((Path(os.environ['PILOT_ROOT']) / 'inputs/sample_manifest.json').read_text())
variant = next(v for v in manifest['variants'] if v['label'] == root.name)
assert summary['row_count'] == variant['row_count'], summary['row_count']
assert summary['unique_tile_field_count'] == manifest['per_state'] * len(manifest['states'])
assert summary['model_variant'] == 'annual' and summary['year_effect'] == 'fixed'
assert summary['sampling_mode'] == 'direct_centered'
assert set(summary['model_covars']) == {
    'tillage_prop_01', 'nccpi3corn', 'vpdmax_7', 'tillage_prop_01*vpdmax_7',
    'tillage_prop_01*nccpi3corn', 'year_factor'
}
(root / 'exposure_manifest.json').write_text(json.dumps(variant, indent=2) + '\n')
if not diagnostics['rhat_ess_screen_pass']:
    raise SystemExit('Fit completed but failed the all-parameter convergence screen: ' + json.dumps(diagnostics))
print('Completed and passed convergence screen:', root.name)
PY
