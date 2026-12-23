# Integration check with an existing annual/fixed-year neighborhood brms fit.
# Usage: Rscript test_extended_county_predict_tillage.R SCRIPT DATA_CSV FIT_RDS FIPS [BATCH_FIELDS]
# Evaluates the unchanged production script, limiting its field loop to two fields.
test_args <- commandArgs(trailingOnly = TRUE)
stopifnot(length(test_args) %in% c(4L, 5L))
script <- normalizePath(test_args[1])
run_args <- c(normalizePath(test_args[2]), normalizePath(test_args[3]), test_args[4])
if (length(test_args) == 5L) run_args <- c(run_args, test_args[5])
workdir <- tempfile("tillage-prediction-test-")
dir.create(workdir)
setwd(workdir)
env <- new.env(parent = globalenv())
env$commandArgs <- function(trailingOnly = FALSE) run_args
prediction_calls <- 0L
env$posterior_predict <- function(...) {
  prediction_calls <<- prediction_calls + 1L
  result <- brms::posterior_predict(...)
  stopifnot(nrow(result) == 10000L, ncol(result) %in% c(9L, 18L))
  result
}
for (expr in parse(script)) {
  eval(expr, env)
  if (is.call(expr) && identical(expr[[1]], as.name("<-")) &&
      identical(expr[[2]], as.name("field_list"))) {
    env$field_list <- head(env$field_list, 2L)
  }
}

# Scaling is computed over exactly the neighborhood rows used to fit the model.
stopifnot(nrow(env$this_df) == nrow(env$this_county_fit$data))
for (name in c("tillage_prop_01", "vpdmax_7", "nccpi3corn")) {
  stopifnot(max(abs(as.numeric(scale(env$this_df[[name]])) -
                     env$this_county_fit$data[[name]])) < 1e-12)
}

result <- env$county_upside_downside
stopifnot(prediction_calls == 4L * ceiling(length(env$field_list) / env$batch_fields),
          nrow(result) == 9L * length(env$field_list),
          all(as.character(result$year_factor) == "2016"),
          !any(grepl("RCI|rci", names(result))))
for (field in env$field_list) {
  r <- result[result$tile_field_ID == field, ]
  current <- mean(env$this_county_dat$tillage_prop_01[
    env$this_county_dat$tile_field_ID == field])
  stopifnot(identical(r$tillage_name, rep(c("High Til", "Current", "Low Til"), 3)),
            max(abs(r$tillage_prop_01_raw - rep(c(0, current, 1), 3))) < 1e-12,
            identical(r$vpdmax_7_raw, rep(c(18, 20, 22), each = 3)))
}
# Batching must preserve scenario order and the same conditional expected yields.
per_field <- lapply(env$field_list, function(field) env$get_preddata_onefield(
  field, 2016, env$this_county_dat, scaling_factors = env$this_scaling_factors,
  vpd_month = 7))
combined <- dplyr::bind_rows(per_field)
last_batch <- dplyr::bind_rows(per_field[env$first:env$last])
stopifnot(isTRUE(all.equal(last_batch, env$newdata)))
batched_mean <- brms::posterior_epred(env$this_county_fit, newdata = combined,
                                     draw_ids = 1:10)
separate_mean <- do.call(cbind, lapply(per_field, function(d) {
  brms::posterior_epred(env$this_county_fit, newdata = d, draw_ids = 1:10)
}))
stopifnot(max(abs(batched_mean - separate_mean)) < 1e-10)
q <- as.matrix(result[, grepl("^PPD_", names(result))])
p <- as.matrix(result[, grepl("^PMY_CDF_", names(result))])
stopifnot(all(is.finite(q)), all(is.finite(p)), all(p >= 0 & p <= 1),
          all(apply(q, 1, function(x) all(diff(x) >= 0))),
          all(apply(p, 1, function(x) all(diff(x) >= 0))))

# Verify the retained original percentile/CDF calculations against known draws.
grid <- env$newdata
draws <- matrix(rep(seq_len(100), nrow(grid)), nrow = 100)
grid$field_median_yield <- 40
known <- env$upside_downside_onefield(list(newdata = grid, posterior_samples = draws),
                                    this_FIPS = run_args[3])
stopifnot(all(known$PPD_0.5 == 50.5), all(known$PMY_CDF_1 == .4))
stopifnot(file.exists(paste0("extended_predict_tillage_county_upside_downside_",
                            run_args[3], ".csv")))
cat("PASS: batched predictions match fieldwise expected yields; four calls per batch, nine scenarios, scaling, quantiles and CDFs\n")
