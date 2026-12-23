.libPaths(c(
  "/mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/lib/R/library",
  "/mnt/research/Viens_AgroEco_Lab/RLib4.3.3",
  .libPaths()
))

# Neighborhood_fit_chkptstanr.R
#
# Purpose:
# Fit a Gaussian brms model for field-level yield using either uninterrupted
# centered CmdStan sampling or the legacy resumable chkptstanr sampler.
#
# Required inputs:
# 1. <data_csv>
#    Path to a CSV file containing the modeling dataset. The script expects at
#    least these columns:
#    - unscaled_yield
#    - tile_field_ID
#    - tillage_prop_01
#    - nccpi3corn
#    - vpdmax_7
#    - year
# 2. <checkpoint_dir>
#    Directory where checkpoint files and final outputs will be written.
#
# Optional command-line inputs:
# 3. [output_model_rds]
#    Path where the final fitted brms model is saved when all checkpoints finish.
# 4. [fit_summary_json]
#    Path for a JSON summary describing the fit inputs, status, and outputs.
# 5. [iter_warmup]
# 6. [iter_sampling]
# 7. [iter_per_chkpt]
# 8. [chains]
# 9. [seed]
# 10. [stop_after]
# 11. [reset]
# 12. [wall_clock_limit_seconds]
# 13. [wall_clock_margin_seconds]
# 14. [model_variant]
# 15. [year_reference]
# 16. [year_effect]
# 17. [year_trend_origin]
# 18. [data_scope]
# 19. [focal_fips]
# 20. [adapt_delta]
# 21. [sampling_mode]: checkpointed (legacy default) or direct_centered
#
# Main outputs:
# - output_model_rds when all checkpoints are complete
# - fit_summary_json with run metadata and status
# - checkpoint_dir/run_status.txt with a simple completion/resume status message
# - checkpoint_dir/cp_info/ and checkpoint_dir/cp_samples/ created by chkptstanr
# - checkpoint_dir/fit.rds when all checkpoints are complete
# - checkpoint_dir/fit_summary.csv when all checkpoints are complete
# - checkpoint_dir/checkpoint_draws.rds when partial checkpoint draws can be combined
# - checkpoint_dir/checkpoint_draws_summary.csv when partial checkpoint draws can be summarized
#
# Checkpoint-specific outputs written to <checkpoint_dir>:
# - cp_info/ and cp_samples/ checkpoint files created by chkptstanr
# - run_status.txt with a simple completion/resume status message
# - fit.rds when all checkpoints are complete
# - fit_summary.csv when all checkpoints are complete
# - checkpoint_draws.rds when partial checkpoint draws can be combined
# - checkpoint_draws_summary.csv when partial checkpoint draws can be summarized
#
# Behavior:
# - Standardizes key numeric predictors before fitting
# - Fits a model with fixed effects plus a random intercept for tile_field_ID
# - Stops early when close to a wall-clock limit so the run can resume later
# - Saves either a final fit or the best available partial posterior summary

library(tidyverse)
library(brms)
library(cmdstanr)
library(posterior)
library(jsonlite)

# This script is designed to run from the command line inside a batch job.
# The first two arguments are required; the rest let the caller tune runtime behavior.
args <- commandArgs(trailingOnly = TRUE)
if (length(args) < 2) {
  stop(
    paste(
      "Usage:",
      "Rscript Neighborhood_fit_chkptstanr.R <data_csv> <checkpoint_dir> [output_model_rds] [fit_summary_json]",
      "[iter_warmup] [iter_sampling] [iter_per_chkpt] [chains] [seed] [stop_after] [reset]",
      "[wall_clock_limit_seconds] [wall_clock_margin_seconds] [model_variant] [year_reference] [year_effect] [year_trend_origin]",
      "[data_scope] [focal_fips] [adapt_delta] [sampling_mode]"
    )
  )
}

dat_path <- args[1]
checkpoint_dir <- args[2]
output_model_rds <- if (length(args) >= 3 && nzchar(args[3])) args[3] else file.path(dirname(checkpoint_dir), "output_model")
fit_summary_json <- if (length(args) >= 4 && nzchar(args[4])) args[4] else file.path(dirname(checkpoint_dir), "fit_summary.json")
iter_warmup <- if (length(args) >= 5) as.integer(args[5]) else 250L
iter_sampling <- if (length(args) >= 6) as.integer(args[6]) else 2500L
iter_per_chkpt <- if (length(args) >= 7) as.integer(args[7]) else 250L
chains <- if (length(args) >= 8) as.integer(args[8]) else 3L
seed <- if (length(args) >= 9) as.integer(args[9]) else 1234L
stop_after <- if (length(args) >= 10 && nzchar(args[10])) as.integer(args[10]) else NULL
reset <- if (length(args) >= 11) as.logical(as.integer(args[11])) else FALSE
wall_clock_limit_seconds <- if (length(args) >= 12 && nzchar(args[12])) as.integer(args[12]) else NULL
wall_clock_margin_seconds <- if (length(args) >= 13 && nzchar(args[13])) as.integer(args[13]) else 600L
model_variant <- if (length(args) >= 14 && nzchar(args[14])) args[14] else "annual"
if (!model_variant %in% c("annual", "within_between", "within_between_vpd")) {
  stop("model_variant must be one of: annual, within_between, within_between_vpd")
}
year_reference <- if (length(args) >= 15 && nzchar(args[15])) as.integer(args[15]) else 2016L
if (is.na(year_reference)) {
  stop("year_reference must be an integer year")
}
year_effect <- if (length(args) >= 16 && nzchar(args[16])) args[16] else "fixed"
if (!year_effect %in% c("fixed", "trend", "random", "random_trend")) {
  stop("year_effect must be one of: fixed, trend, random, random_trend")
}
year_trend_origin <- if (length(args) >= 17 && nzchar(args[17])) as.integer(args[17]) else 2005L
if (is.na(year_trend_origin)) {
  stop("year_trend_origin must be an integer year")
}
data_scope <- if (length(args) >= 18 && nzchar(args[18])) args[18] else "neighborhood"
if (!data_scope %in% c("neighborhood", "focal")) {
  stop("data_scope must be one of: neighborhood, focal")
}
focal_fips <- if (length(args) >= 19 && nzchar(args[19])) args[19] else NULL
if (data_scope == "focal" && is.null(focal_fips)) {
  stop("focal_fips is required when data_scope=focal")
}
focal_fips_int <- if (is.null(focal_fips)) NULL else suppressWarnings(as.integer(focal_fips))
if (data_scope == "focal" && is.na(focal_fips_int)) {
  stop("focal_fips must be an integer FIPS code")
}
adapt_delta <- if (length(args) >= 20 && nzchar(args[20])) as.numeric(args[20]) else 0.90
if (is.na(adapt_delta) || adapt_delta <= 0 || adapt_delta >= 1) {
  stop("adapt_delta must be a number strictly between 0 and 1")
}
sampling_mode <- if (length(args) >= 21 && nzchar(args[21])) args[21] else "checkpointed"
if (!sampling_mode %in% c("checkpointed", "direct_centered")) {
  stop("sampling_mode must be checkpointed or direct_centered")
}
if (sampling_mode == "direct_centered") {
  if (year_effect %in% c("random", "random_trend")) {
    stop("direct_centered currently supports fixed or trend year effects only")
  }
  if (!is.null(stop_after) || reset) {
    stop("direct_centered requires a fresh output directory and does not accept stop_after/reset")
  }
  if (any(!is.finite(c(iter_warmup, iter_sampling, chains))) ||
      iter_warmup < 1L || iter_sampling < 4L || chains < 2L) {
    stop("direct_centered requires positive warmup, at least 4 sampling iterations and 2 chains")
  }
  if (length(list.files(checkpoint_dir, all.files = TRUE, no.. = TRUE)) ||
      file.exists(output_model_rds) || file.exists(fit_summary_json)) {
    stop("direct_centered refuses existing outputs; use a fresh fit_root for a new run")
  }
}

# chkptstanr saves progress in chunks, so we can resume a long Stan run later.
expected_checkpoints <- as.integer(ceiling((iter_warmup + iter_sampling) / iter_per_chkpt))
if (sampling_mode == "direct_centered") expected_checkpoints <- NULL
completed_checkpoints <- NULL
direct_diagnostics <- NULL
response_offset <- 0
status_file <- file.path(checkpoint_dir, "run_status.txt")
checkpoint_file <- file.path(checkpoint_dir, "checkpoint.json")
target_iter <- iter_warmup + iter_sampling

write_status <- function(status_text) {
  writeLines(status_text, status_file)
  message(status_text)
}

checkpoint_fips <- basename(dirname(dirname(normalizePath(checkpoint_dir, winslash = "/", mustWork = FALSE))))

write_checkpoint <- function(status_text, completed_iter) {
  payload <- list(
    fips = checkpoint_fips,
    log_path = normalizePath(status_file, winslash = "/", mustWork = FALSE),
    status = status_text,
    completed_iter = as.integer(completed_iter),
    target_iter = as.integer(target_iter)
  )
  write_json(payload, checkpoint_file, auto_unbox = TRUE, pretty = TRUE)
}

wall_clock_start <- Sys.time()
wall_clock_deadline <- if (is.null(wall_clock_limit_seconds)) NULL else wall_clock_start + wall_clock_limit_seconds
wall_clock_remaining <- function() {
  if (is.null(wall_clock_deadline)) {
    return(Inf)
  }
  as.numeric(difftime(wall_clock_deadline, Sys.time(), units = "secs"))
}

should_stop_for_time <- function() {
  if (is.null(wall_clock_deadline)) {
    return(FALSE)
  }
  wall_clock_remaining() <= wall_clock_margin_seconds
}

dir.create(checkpoint_dir, recursive = TRUE, showWarnings = FALSE)
dir.create(dirname(output_model_rds), recursive = TRUE, showWarnings = FALSE)
dir.create(dirname(fit_summary_json), recursive = TRUE, showWarnings = FALSE)
write_checkpoint("pending", 0L)

# Try a few known CmdStan locations so the script can run on shared infrastructure
# without requiring every caller to set CMDSTAN manually.
cmdstan_candidates <- c(
  Sys.getenv("CMDSTAN", unset = ""),
  "/mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/cmdstan/current",
  "/mnt/research/Viens_AgroEco_Lab/.cmdstan/cmdstan-2.35.0"
)
cmdstan_candidates <- cmdstan_candidates[nzchar(cmdstan_candidates)]
cmdstan_path_to_use <- cmdstan_candidates[file.exists(cmdstan_candidates)][1]
if (is.na(cmdstan_path_to_use) || !nzchar(cmdstan_path_to_use)) {
  stop("No CmdStan installation found.")
}
set_cmdstan_path(cmdstan_path_to_use)

this_df <- read_csv(dat_path, show_col_types = FALSE)

input_row_count <- nrow(this_df)
if (data_scope == "focal") {
  if (!"FIPS" %in% colnames(this_df)) {
    stop("input data must contain FIPS when data_scope=focal")
  }
  this_df <- this_df %>%
    filter(as.integer(FIPS) == focal_fips_int)
  if (nrow(this_df) == 0) {
    stop("input data has zero rows for focal_fips=", focal_fips)
  }
}

year_covars <- switch(
  year_effect,
  fixed = "year_factor",
  trend = "year_trend",
  random = character(0),
  random_trend = "year_trend"
)

# These are the fixed-effect terms included in the regression. The optional
# within_between variants follow the original RiskModel approach: they separate
# persistent between-field tillage differences from annual within-field changes.
# The within_between_vpd variant additionally decomposes VPD into its field mean
# and annual deviation. NCCPI remains a between-field predictor because it is
# time-invariant within the source fields.
if (model_variant == "within_between_vpd") {
  model_covars <- c(c(
    "mean_tillage_prop_01",
    "within_tillage_prop_01",
    "nccpi3corn",
    "mean_vpdmax_7",
    "within_vpdmax_7",
    "within_tillage_prop_01:vpdmax_7",
    "mean_tillage_prop_01:vpdmax_7",
    "mean_tillage_prop_01:nccpi3corn"
  ), year_covars)
  priors_unscaled <- data.frame(
    parameter = c(
      "mean_tillage_prop_01",
      "within_tillage_prop_01",
      "nccpi3corn",
      "mean_vpdmax_7",
      "within_vpdmax_7"
    ),
    scalar_par = c("tillage_prop_01", "tillage_prop_01", "nccpi3corn", "vpdmax_7", "vpdmax_7"),
    linear_effect_yieldscale = c(26, 26, 1150, -20, -20)
  )
} else if (model_variant == "within_between") {
  model_covars <- c(c(
    "mean_tillage_prop_01",
    "within_tillage_prop_01",
    "nccpi3corn",
    "vpdmax_7",
    "within_tillage_prop_01*vpdmax_7",
    "mean_tillage_prop_01*vpdmax_7",
    "mean_tillage_prop_01*nccpi3corn"
  ), year_covars)
  priors_unscaled <- data.frame(
    parameter = c("mean_tillage_prop_01", "within_tillage_prop_01", "nccpi3corn", "vpdmax_7"),
    scalar_par = c("tillage_prop_01", "tillage_prop_01", "nccpi3corn", "vpdmax_7"),
    linear_effect_yieldscale = c(26, 26, 1150, -20)
  )
} else {
  model_covars <- c(c(
    "tillage_prop_01",
    "nccpi3corn",
    "vpdmax_7",
    "tillage_prop_01*vpdmax_7",
    "tillage_prop_01*nccpi3corn"
  ), year_covars)
  priors_unscaled <- data.frame(
    parameter = c("tillage_prop_01", "nccpi3corn", "vpdmax_7"),
    scalar_par = c("tillage_prop_01", "nccpi3corn", "vpdmax_7"),
    linear_effect_yieldscale = c(26, 1150, -20)
  )
}

if (year_effect %in% c("trend", "random_trend")) {
  priors_unscaled <- bind_rows(
    priors_unscaled,
    data.frame(
      parameter = "year_trend",
      scalar_par = "year_trend",
      linear_effect_yieldscale = 15
    )
  )
}

# Keep the original scaling values so priors can roughly match the scale
# of each main-effect predictor before standardization.
this_scaling_factors <- data.frame(
  param = c("tillage_prop_01", "nccpi3corn", "vpdmax_7", "year_trend"),
  mean = c(
    mean(this_df$tillage_prop_01),
    mean(this_df$nccpi3corn),
    mean(this_df$vpdmax_7),
    year_trend_origin
  ),
  sd = c(
    sd(this_df$tillage_prop_01),
    sd(this_df$nccpi3corn),
    sd(this_df$vpdmax_7),
    1
  )
)

available_years <- sort(unique(as.integer(this_df$year[!is.na(this_df$year)])))
if (year_effect == "fixed" && !year_reference %in% available_years) {
  stop(
    "year_reference ", year_reference,
    " is absent from the input data; available years: ",
    paste(available_years, collapse = ", ")
  )
}

# Standardizing numeric predictors usually makes HMC sampling more stable.
if (model_variant %in% c("within_between", "within_between_vpd")) {
  this_county_dat <- this_df %>%
    drop_na(unscaled_yield, tile_field_ID, tillage_prop_01, nccpi3corn, vpdmax_7, year) %>%
    mutate(
      tillage_prop_01 = as.numeric(scale(tillage_prop_01)),
      nccpi3corn = as.numeric(scale(nccpi3corn)),
      vpdmax_7 = as.numeric(scale(vpdmax_7)),
      year_factor = if (year_effect == "fixed") relevel(factor(year), ref = as.character(year_reference)) else factor(year),
      year_trend = as.numeric(year - year_trend_origin)
    ) %>%
    group_by(tile_field_ID) %>%
    mutate(
      mean_tillage_prop_01 = mean(tillage_prop_01),
      within_tillage_prop_01 = tillage_prop_01 - mean_tillage_prop_01
    ) %>%
    ungroup()
} else {
  this_county_dat <- this_df %>%
    drop_na(unscaled_yield, tile_field_ID, tillage_prop_01, nccpi3corn, vpdmax_7, year) %>%
    mutate(
      tillage_prop_01 = as.numeric(scale(tillage_prop_01)),
      nccpi3corn = as.numeric(scale(nccpi3corn)),
      vpdmax_7 = as.numeric(scale(vpdmax_7)),
      year_factor = if (year_effect == "fixed") relevel(factor(year), ref = as.character(year_reference)) else factor(year),
      year_trend = as.numeric(year - year_trend_origin)
    ) %>%
    ungroup()
}

if (model_variant == "within_between_vpd") {
  this_county_dat <- this_county_dat %>%
    group_by(tile_field_ID) %>%
    mutate(
      mean_vpdmax_7 = mean(vpdmax_7),
      within_vpdmax_7 = vpdmax_7 - mean_vpdmax_7
    ) %>%
    ungroup()
}

if (nrow(this_county_dat) == 0) {
  stop("county data has zero rows after dropping NA model fields")
}

# The model uses field-level random intercepts so repeated observations from the
# same field can share information without being treated as independent.
random_terms <- c("(1 | tile_field_ID)")
if (year_effect %in% c("random", "random_trend")) {
  random_terms <- c(random_terms, "(1 | year_factor)")
}

formula <- brms::bf(
  as.formula(
    paste0(
      "unscaled_yield ~ ",
      paste(c(model_covars, random_terms), collapse = " + ")
    )
  )
)

# Use a domain-informed prior for the intercept and weakly informative priors
# for main effects. Interaction terms keep brms defaults here.
prior <- prior_string("normal(2250,500)", class = "Intercept")
for (i in seq_along(model_covars)) {
  this_cov <- model_covars[i]
  if (!grepl("*", this_cov, fixed = TRUE) && this_cov %in% priors_unscaled$parameter) {
    ind <- which(priors_unscaled$parameter == this_cov)
    if (length(ind) == 1) {
      scaled_sd <- this_scaling_factors$sd[
        this_scaling_factors$param == priors_unscaled$scalar_par[ind]
      ]
      scaled_val <- priors_unscaled$linear_effect_yieldscale[ind] * scaled_sd
      prior <- prior + prior_string(
        paste0("normal(", scaled_val, ",", abs(scaled_val), ")"),
        class = "b",
        coef = this_cov
      )
    }
  }
}

message("Rows: ", nrow(this_county_dat))
message("Unique tile_field_ID: ", dplyr::n_distinct(this_county_dat$tile_field_ID))
message("Checkpoint dir: ", checkpoint_dir)
message("Output model path: ", output_model_rds)
message("Fit summary path: ", fit_summary_json)
message(
  "Config: model_variant=", model_variant,
  ", data_scope=", data_scope,
  ", focal_fips=", if (is.null(focal_fips)) "" else focal_fips,
  ", adapt_delta=", adapt_delta,
  ", year_reference=", year_reference,
  ", year_effect=", year_effect,
  ", year_trend_origin=", year_trend_origin,
  ", iter_warmup=", iter_warmup,
  ", iter_sampling=", iter_sampling,
  ", iter_per_chkpt=", iter_per_chkpt,
  ", chains=", chains,
  ", seed=", seed,
  ", stop_after=", if (is.null(stop_after)) "NULL" else stop_after,
  ", reset=", reset,
  ", wall_clock_limit_seconds=", if (is.null(wall_clock_limit_seconds)) "NULL" else wall_clock_limit_seconds,
  ", wall_clock_margin_seconds=", wall_clock_margin_seconds
)
message("Expected checkpoints: ", expected_checkpoints)

write_fit_summary <- function(status_text, final_fit_path = NULL, partial_draws_path = NULL, partial_summary_path = NULL) {
  fit_summary <- list(
    input_csv = normalizePath(dat_path, winslash = "/", mustWork = FALSE),
    input_md5 = unname(tools::md5sum(dat_path)),
    checkpoint_dir = normalizePath(checkpoint_dir, winslash = "/", mustWork = FALSE),
    output_model_rds = normalizePath(output_model_rds, winslash = "/", mustWork = FALSE),
    fit_summary_json = normalizePath(fit_summary_json, winslash = "/", mustWork = FALSE),
    row_count = nrow(this_county_dat),
    input_row_count = input_row_count,
    unique_tile_field_count = dplyr::n_distinct(this_county_dat$tile_field_ID),
    focal_fips = sort(unique(this_county_dat$FIPS)),
    model_variant = model_variant,
    sampling_mode = sampling_mode,
    response_offset = response_offset,
    diagnostics = direct_diagnostics,
    data_scope = data_scope,
    requested_focal_fips = focal_fips,
    adapt_delta = adapt_delta,
    chains = chains,
    iter_warmup = iter_warmup,
    iter_sampling = iter_sampling,
    seed = seed,
    year_reference = year_reference,
    year_effect = year_effect,
    year_trend_origin = year_trend_origin,
    model_covars = model_covars,
    scaling = this_scaling_factors,
    completed_checkpoints = completed_checkpoints,
    expected_checkpoints = expected_checkpoints,
    status = status_text,
    final_fit_path = if (is.null(final_fit_path)) NULL else normalizePath(final_fit_path, winslash = "/", mustWork = FALSE),
    partial_draws_path = if (is.null(partial_draws_path)) NULL else normalizePath(partial_draws_path, winslash = "/", mustWork = FALSE),
    partial_summary_path = if (is.null(partial_summary_path)) NULL else normalizePath(partial_summary_path, winslash = "/", mustWork = FALSE),
    note = paste0(
      sampling_mode, " neighborhood fit uses model_variant=", model_variant,
      ", year_effect=", year_effect,
      ", and data_scope=", data_scope, "."
    )
  )
  write_json(fit_summary, fit_summary_json, auto_unbox = TRUE, pretty = TRUE)
}

if (sampling_mode == "direct_centered") {
  script_file <- sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[1])
  source(file.path(dirname(normalizePath(script_file)), "direct_centered_fit.R"))
  write_checkpoint("running", 0L)
  write_status("running uninterrupted sampling")
  tryCatch({
    result <- fit_direct_centered(formula, this_county_dat, prior, checkpoint_dir,
                                  chains, iter_warmup, iter_sampling, seed, adapt_delta)
    response_offset <- result$response_offset
    direct_diagnostics <- result$diagnostics
    saveRDS(result$fit, file.path(checkpoint_dir, "fit.rds"))
    saveRDS(result$fit, output_model_rds)
    readr::write_csv(
      as_tibble(as.data.frame(summary(result$fit)$fixed), rownames = "term"),
      file.path(checkpoint_dir, "fit_summary.csv")
    )
    write_fit_summary("process complete.", final_fit_path = output_model_rds)
    write_checkpoint("complete", target_iter)
    write_status("process complete.")
  },
    error = function(e) {
      write_checkpoint("failed", 0L)
      write_status(paste("failed:", conditionMessage(e)))
      write_fit_summary(paste("failed:", conditionMessage(e)))
      stop(e)
    }
  )
  quit(save = "no", status = 0L)
}

library(chkptstanr)
# stop_after is a hard iteration cap for this invocation. This permits a
# warmup-only invocation (for example, stop_after == iter_warmup) whose saved
# Stan state can be resumed by a later invocation.
current_stop_after <- if (is.null(stop_after)) expected_checkpoints * iter_per_chkpt else stop_after
fit <- NULL
repeat {
  if (should_stop_for_time()) {
    message("Stopping before next checkpoint chunk to preserve wall-clock margin.")
    break
  }
  next_stop_after <- min(current_stop_after, expected_checkpoints * iter_per_chkpt)
  message(
    "Starting chkpt_brms with stop_after=", next_stop_after,
    ", wall_clock_remaining_seconds=", round(wall_clock_remaining(), 1)
  )
  fit <- tryCatch(
    chkptstanr::chkpt_brms(
      formula = formula,
      data = this_county_dat,
      family = gaussian(),
      prior = prior,
      iter_adaptation = max(20L, min(150L, iter_per_chkpt)),
      iter_warmup = iter_warmup,
      iter_sampling = iter_sampling,
      iter_per_chkpt = iter_per_chkpt,
      parallel_chains = min(chains, 4L),
      threads_per = 1L,
      chkpt_progress = TRUE,
      control = list(adapt_delta = adapt_delta, max_treedepth = 10),
      seed = seed,
      stop_after = next_stop_after,
      reset = reset,
      path = checkpoint_dir
    ),
    error = function(e) {
      # Returning NULL lets the script exit gracefully and preserve any
      # checkpoint files that were already written.
      message("chkpt_brms error: ", conditionMessage(e))
      NULL
    }
  )
  if (is.null(fit)) {
    break
  }
  completed_checkpoints <- length(list.files(file.path(checkpoint_dir, "cp_info"), pattern = "^cp_info_[0-9]+\\.rds$", full.names = TRUE))
  if (completed_checkpoints >= expected_checkpoints) {
    break
  }
  if (!is.null(stop_after)) {
    message("Reached explicit stop_after cap for this invocation.")
    break
  }
  if (should_stop_for_time()) {
    break
  }
  current_stop_after <- min(current_stop_after + iter_per_chkpt, expected_checkpoints * iter_per_chkpt)
}

completed_checkpoints <- length(list.files(file.path(checkpoint_dir, "cp_info"), pattern = "^cp_info_[0-9]+\\.rds$", full.names = TRUE))
if (!is.null(fit) && completed_checkpoints >= expected_checkpoints) {
  # When every checkpoint is present, save the full fit object plus a compact
  # coefficient summary that is easy to inspect downstream.
  fit_rds <- file.path(checkpoint_dir, "fit.rds")
  fit_summary <- file.path(checkpoint_dir, "fit_summary.csv")
  saveRDS(fit, file = fit_rds)
  saveRDS(fit, file = output_model_rds)
  readr::write_csv(
    as_tibble(as.data.frame(summary(fit)$fixed), rownames = "term"),
    fit_summary
  )
  message("Saved fit to: ", fit_rds)
  message("Saved fit to legacy output path: ", output_model_rds)
  message("Saved summary to: ", fit_summary)
  write_fit_summary("process complete.", final_fit_path = output_model_rds)
  write_checkpoint("complete", target_iter)
  write_status("process complete.")
} else {
  sample_files <- list.files(file.path(checkpoint_dir, "cp_samples"), full.names = TRUE)
  cp_info_files <- list.files(
    file.path(checkpoint_dir, "cp_info"),
    pattern = "^cp_info_[0-9]+\\.rds$",
    full.names = TRUE
  )
  completed_checkpoints <- length(cp_info_files)
  if (length(sample_files) > 0) {
    # If the run stopped midstream, we can still combine the checkpoint draws
    # collected so far and summarize the partial posterior.
    empty_fit <- brms::brm(
      formula = formula,
      data = this_county_dat,
      family = gaussian(),
      prior = prior,
      empty = TRUE
    )
    empty_fit$path <- checkpoint_dir
    draws <- chkptstanr::combine_chkpt_draws(empty_fit)
    draws_rds <- file.path(checkpoint_dir, "checkpoint_draws.rds")
    draws_summary <- file.path(checkpoint_dir, "checkpoint_draws_summary.csv")
    saveRDS(draws, file = draws_rds)
    draws_tbl <- posterior::summarise_draws(
      draws,
      mean,
      sd,
      ~posterior::quantile2(.x, probs = c(0.05, 0.95))
    ) %>%
      as_tibble()
    readr::write_csv(draws_tbl, draws_summary)
    message("Saved combined checkpoint draws to: ", draws_rds)
    message("Saved checkpoint draws summary to: ", draws_summary)
    if (completed_checkpoints >= expected_checkpoints) {
      write_fit_summary(
        "process complete.",
        partial_draws_path = draws_rds,
        partial_summary_path = draws_summary
      )
      write_checkpoint("complete", target_iter)
      write_status("process complete.")
    } else {
      write_fit_summary(
        "resume to process the next batch",
        partial_draws_path = draws_rds,
        partial_summary_path = draws_summary
      )
      write_checkpoint("needs_more", completed_checkpoints * iter_per_chkpt)
      write_status("resume to process the next batch")
    }
  } else {
    message("Run stopped before any sample chunks were available.")
    if (completed_checkpoints >= expected_checkpoints) {
      write_fit_summary("process complete.")
      write_checkpoint("complete", target_iter)
      write_status("process complete.")
    } else {
      write_fit_summary("resume to process the next batch")
      write_checkpoint("needs_more", completed_checkpoints * iter_per_chkpt)
      write_status("resume to process the next batch")
    }
  }
}
