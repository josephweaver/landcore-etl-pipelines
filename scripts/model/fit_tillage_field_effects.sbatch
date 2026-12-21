#!/usr/bin/env bash
#SBATCH --partition=general-short
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --time=01:00:00
#SBATCH --array=0-9%2
set -euo pipefail
root="${1:?Supply comparison root}"
if ! source /mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/activate.sh; then
  echo 'R environment activation failed' >&2
  exit 1
fi
module is-loaded R/4.3.2-gfbf-2023a
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MAKEFLAGS=-j4
read -r specification exposure < <(python3 - "$root" <<'PY'
import hashlib,json,os,sys
from pathlib import Path
root=Path(sys.argv[1])
manifest=json.loads((root/'comparison_manifest.json').read_text())
for name, expected in manifest['code_sha256'].items():
    assert hashlib.sha256((root/'scripts'/name).read_bytes()).hexdigest()==expected,name
assert hashlib.sha256((root/'inputs/common_cohort.csv').read_bytes()).hexdigest()==manifest['cohort_sha256']
task=manifest['tasks'][int(os.environ['SLURM_ARRAY_TASK_ID'])]
print(task['specification'],task['label'])
PY
)
Rscript "$root/scripts/fit_tillage_field_effects.R" "$root" "$specification" "$exposure"
