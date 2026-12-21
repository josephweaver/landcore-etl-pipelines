#!/usr/bin/env bash
#SBATCH --partition=general-short
#SBATCH --cpus-per-task=4
#SBATCH --mem=32G
#SBATCH --time=04:00:00
set -euo pipefail
if [[ $# -lt 3 ]]; then
  echo 'Usage: sbatch fit_neighborhood_direct.sbatch INPUT_CSV FIT_ROOT FIPS [focal|neighborhood] [annual|within_between|within_between_vpd]' >&2
  exit 2
fi
if ! source /mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/activate.sh; then
  echo 'R environment activation failed' >&2
  exit 1
fi
module is-loaded R/4.3.2-gfbf-2023a
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MAKEFLAGS=-j4
# Slurm copies this wrapper to its spool directory; resolve R assets explicitly.
model_script_dir="${MODEL_SCRIPT_DIR:?Set MODEL_SCRIPT_DIR to the staged scripts/model directory}"
county_fit_dir="$2/$3"
mkdir -p "$county_fit_dir"
Rscript "$model_script_dir/Neighborhood_fit_chkptstanr.R" \
  "$1" "$county_fit_dir/run/chkpt" "$county_fit_dir/output_model" \
  "$county_fit_dir/fit_summary.json" \
  1000 2500 250 4 1234 "" 0 14400 300 \
  "${5:-annual}" 2016 fixed 2005 "${4:-neighborhood}" "$3" 0.90 direct_centered
