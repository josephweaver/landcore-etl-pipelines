#!/usr/bin/env bash
#SBATCH --partition=general-short
#SBATCH --cpus-per-task=1
#SBATCH --mem=8G
#SBATCH --time=00:30:00
set -euo pipefail
root="${1:?Supply selection run root}"
python3 - "$root" <<'PY'
import hashlib,json,sys
from pathlib import Path
root=Path(sys.argv[1])
manifest=json.loads((root/'code_manifest.json').read_text())
for name,expected in manifest.items():
    assert hashlib.sha256((root/name).read_bytes()).hexdigest()==expected,name
PY
python3 "$root/scripts/model/find_tillage_switchers.py" \
  --source-db /mnt/scratch/weave151/tillage-direct-20261001-retry/preserved_intermediates/recovery/join.sqlite3 \
  --output-dir "$root/results" --min-pre 4 --min-post 4 \
  --pilot-fields /mnt/scratch/weave151/tillage-lag-pilot-20261023/inputs/selected_fields.csv
