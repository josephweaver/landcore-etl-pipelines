# SCYM soy RCI predictions using each county's frozen fitting inputs.
.libPaths(c(
  "/mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/lib/R/library",
  "/mnt/research/Viens_AgroEco_Lab/RLib4.3.3", .libPaths()
))
suppressPackageStartupMessages(library(tidyverse))
suppressPackageStartupMessages(library(brms))

prepare_scym_soy <- function(data_path, fit_path, fips) {
  raw <- read_csv(data_path, show_col_types = FALSE)
  parameters <- c("annual_RCI", "vpdmax_7", "vpdmax_8", "NCCPI")
  centers <- vapply(raw[parameters], mean, numeric(1), na.rm = TRUE)
  scales <- vapply(raw[parameters], sd, numeric(1), na.rm = TRUE)
  if (any(!is.finite(scales) | scales <= 0)) stop("Invalid fitting scales")
  # Match Soy_Neighborhood_fit_with_checkpoints.R, including operation order.
  training <- raw %>%
    mutate(across(all_of(parameters), ~ as.numeric(scale(.x))), year = year - 2010) %>%
    group_by(tile_field_ID) %>%
    mutate(mean_RCI = mean(annual_RCI), within_RCI = annual_RCI - mean_RCI) %>%
    ungroup() %>%
    drop_na(unscaled_yield, tile_field_ID, mean_RCI, within_RCI, NCCPI, vpdmax_7, year)
  fit <- readRDS(fit_path)
  compare <- c("tile_field_ID", "unscaled_yield", "mean_RCI",
               "within_RCI", "NCCPI", "vpdmax_7", "year")
  if (nrow(training) != nrow(fit$data)) stop("Training row count differs from fit")
  for (column in compare) {
    if (!isTRUE(all.equal(training[[column]], fit$data[[column]],
                          tolerance = 1e-10, check.attributes = FALSE))) {
      stop("Training data differs from fit in ", column)
    }
  }
  focal <- training %>% filter(sprintf("%05d", as.integer(FIPS)) == fips)
  fields <- focal %>% group_by(tile_field_ID) %>%
    summarise(mean_RCI = first(mean_RCI), NCCPI = first(NCCPI),
              field_median_yield = median(unscaled_yield), .groups = "drop") %>%
    arrange(tile_field_ID)
  if (!nrow(fields)) stop("No focal fields")
  list(fit = fit, fields = fields, centers = centers, scales = scales,
       fips = fips, training_rows = nrow(training),
       negative_response_rows = sum(training$unscaled_yield < 0))
}

# The frozen soybean fitting inputs store July VPD in kPa.
scym_soy_vpd_kpa <- c(1.8, 2.0, 2.2)

scym_soy_newdata <- function(prepared, fields) {
  bind_rows(lapply(seq_len(nrow(fields)), function(index) {
    field <- fields[index, ]
    rci_raw <- c(0, 2.24, 3.1, 3.95, 4.5, 5.2,
                 field$mean_RCI * prepared$scales["annual_RCI"] + prepared$centers["annual_RCI"])
    rci <- (rci_raw - prepared$centers["annual_RCI"]) / prepared$scales["annual_RCI"]
    vpd_raw <- scym_soy_vpd_kpa
    tibble(
      FIPS = prepared$fips, tile_field_ID = field$tile_field_ID,
      rci_name = rep(c("1 crop", "2 crop", "3 crop", "4 crop", "5 crop", "6 crop", "field average"), 3),
      vpd_name = rep(c("normal", "somewhat dry", "dry"), each = 7),
      annual_RCI = rep(rci, 3),
      vpdmax_7 = rep((vpd_raw - prepared$centers["vpdmax_7"]) / prepared$scales["vpdmax_7"], each = 7),
      mean_RCI = field$mean_RCI, NCCPI = field$NCCPI, year = 6,
      field_median_yield = field$field_median_yield,
      annual_RCI_raw = rep(rci_raw, 3), vpdmax_7_raw = rep(vpd_raw, each = 7)
    ) %>% mutate(within_RCI = annual_RCI - mean_RCI)
  }))
}

summarize_scym_soy <- function(draws, newdata) {
  probabilities <- sort(c(seq(0.05, 0.95, 0.05), 0.003, 0.01, 0.025, 0.975, 0.99, 0.997))
  fractions <- seq(0.75, 1.25, 0.05)
  quantiles <- t(vapply(seq_len(ncol(draws)), function(i) {
    as.numeric(quantile(draws[, i], probabilities))
  }, numeric(length(probabilities))))
  cdfs <- t(vapply(seq_len(ncol(draws)), function(i) {
    ecdf(draws[, i])(fractions * newdata$field_median_yield[i])
  }, numeric(length(fractions))))
  colnames(quantiles) <- paste0("PPD_", probabilities)
  colnames(cdfs) <- paste0("PMY_CDF_", fractions)
  if (any(!is.finite(quantiles)) || any(!is.finite(cdfs))) stop("Nonfinite prediction summary")
  bind_cols(newdata %>% select(FIPS, tile_field_ID, rci_name, vpd_name,
                              annual_RCI, vpdmax_7, field_median_yield,
                              annual_RCI_raw, vpdmax_7_raw),
            as_tibble(quantiles), as_tibble(cdfs))
}

run_scym_soy <- function(data_path, fit_path, fips, output_dir,
                         batch_fields = 16L, max_fields = Inf) {
  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(output_dir, "batches"), showWarnings = FALSE)
  identity <- list(data_md5 = unname(tools::md5sum(data_path)),
                   fit_md5 = unname(tools::md5sum(fit_path)), fips = fips,
                   batch_fields = batch_fields, max_fields = max_fields,
                   vpd_kpa = scym_soy_vpd_kpa, year = 2016, repetitions = 4L, seed = 1234L)
  identity_path <- file.path(output_dir, "identity.rds")
  if (file.exists(identity_path) && !identical(readRDS(identity_path), identity)) {
    stop("Prediction identity changed")
  }
  saveRDS(identity, identity_path)
  prepared <- prepare_scym_soy(data_path, fit_path, fips)
  fields <- head(prepared$fields, max_fields)
  starts <- seq.int(1L, nrow(fields), by = batch_fields)
  first_newdata <- scym_soy_newdata(prepared, fields[seq_len(min(2L, nrow(fields))), ])
  # Expected predictions must agree when evaluated together or one field at a time.
  batched <- posterior_epred(prepared$fit, newdata = first_newdata)
  fieldwise <- do.call(cbind, lapply(split(seq_len(nrow(first_newdata)),
                                          rep(seq_len(nrow(first_newdata) / 21L), each = 21L)), function(i) {
    posterior_epred(prepared$fit, newdata = first_newdata[i, ])
  }))
  epred_error <- max(abs(batched - fieldwise))
  if (!is.finite(epred_error) || epred_error > 1e-9) stop("Batch prediction validation failed")
  predictive_draws <- nrow(batched) * 4L
  rm(batched, fieldwise)
  batch_paths <- character(length(starts))
  for (batch in seq_along(starts)) {
    batch_paths[batch] <- file.path(output_dir, "batches", sprintf("%05d.csv", batch))
    if (file.exists(batch_paths[batch])) next
    last <- min(starts[batch] + batch_fields - 1L, nrow(fields))
    newdata <- scym_soy_newdata(prepared, fields[starts[batch]:last, ])
    set.seed(1234L + batch)
    draws <- do.call(rbind, lapply(seq_len(4L), function(repetition) {
      posterior_predict(prepared$fit, newdata = newdata)
    }))
    predictive_draws <- nrow(draws)
    result <- summarize_scym_soy(draws, newdata)
    temporary <- paste0(batch_paths[batch], ".partial")
    write_csv(result, temporary)
    if (!file.rename(temporary, batch_paths[batch])) stop("Could not commit prediction batch")
    message("Completed fields ", starts[batch], "-", last, " of ", nrow(fields))
    rm(draws, result)
    gc(verbose = FALSE)
  }
  output <- file.path(output_dir, paste0("extended_predict_scym_soy_county_upside_downside_", fips, ".csv"))
  temporary <- paste0(output, ".partial")
  for (batch in seq_along(batch_paths)) {
    result <- read_csv(batch_paths[batch], col_types = cols(FIPS = col_character()), show_col_types = FALSE)
    expected <- min(batch_fields, nrow(fields) - starts[batch] + 1L) * 21L
    if (nrow(result) != expected) stop("Unexpected batch row count")
    write_csv(result, temporary, append = batch > 1L)
  }
  if (!file.rename(temporary, output)) stop("Could not commit county predictions")
  summary <- list(fips = fips, fields = nrow(fields), rows = nrow(fields) * 21L,
                  training_rows = prepared$training_rows,
                  negative_response_rows_retained = prepared$negative_response_rows,
                  batch_epred_max_error = epred_error, predictive_draws_per_scenario = predictive_draws,
                  completed_utc = format(Sys.time(), tz = "UTC", usetz = TRUE),
                  output_md5 = unname(tools::md5sum(output)), identity = identity)
  jsonlite::write_json(summary, file.path(output_dir, "complete.json"), auto_unbox = TRUE, pretty = TRUE)
  message("County predictions complete: ", fips)
  invisible(summary)
}

if (sys.nframe() == 0L) {
  args <- commandArgs(trailingOnly = TRUE)
  if (length(args) < 4L) stop("Usage: Rscript Extended_county_predict_scym_soy.R data_csv fit_rds fips output_dir [batch_fields] [max_fields]")
  run_scym_soy(args[1], args[2], args[3], args[4],
               if (length(args) >= 5L) as.integer(args[5]) else 16L,
               if (length(args) >= 6L) as.integer(args[6]) else Inf)
}
