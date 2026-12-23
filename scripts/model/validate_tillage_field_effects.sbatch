#!/usr/bin/env bash
#SBATCH --partition=general-short
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --time=00:10:00
set -euo pipefail
root="${1:?Supply comparison root}"
if ! source /mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/activate.sh; then
  echo 'R environment activation failed' >&2
  exit 1
fi
module is-loaded R/4.3.2-gfbf-2023a
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
Rscript -e '.libPaths(c("/mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/lib/R/library", "/mnt/research/Viens_AgroEco_Lab/RLib4.3.3", .libPaths())); library(brms); library(cmdstanr); library(posterior); library(jsonlite); cat("COMPUTE_NODE_RUNTIME_PASS\n"); print(.libPaths()); print(sessionInfo())'
Rscript "$root/scripts/test_field_effect_design.R" "$root/scripts/field_effect_design.R"
