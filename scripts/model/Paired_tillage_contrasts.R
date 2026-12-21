# Paired expected-yield contrasts for the annual Gaussian identity tillage fit.
# Usage: Rscript Paired_tillage_contrasts.R DATA_CSV FIT_RDS FIPS OUTPUT_DIR
# Differences are in source yield units, which have not been verified as bu/ac.
.libPaths(c("/mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/lib/R/library",
            "/mnt/research/Viens_AgroEco_Lab/RLib4.3.3", .libPaths()))
# Register Stan/Rcpp classes before deserializing the saved fit.
suppressPackageStartupMessages({library(rstan); library(brms); library(dplyr); library(readr)})
args <- commandArgs(TRUE)
stopifnot(length(args) == 4L)
dir.create(args[4], recursive = TRUE, showWarnings = FALSE)
fit <- readRDS(args[2])
stopifnot(fit$family$family == "gaussian", fit$family$link == "identity")
dat <- read_csv(args[1], show_col_types = FALSE)
needed <- c("unscaled_yield", "tile_field_ID", "tillage_prop_01",
            "nccpi3corn", "vpdmax_7", "year")
dat <- dat[complete.cases(dat[, needed]), ]
vars <- c("tillage_prop_01", "nccpi3corn", "vpdmax_7")
centers <- sapply(dat[, vars], mean)
scales <- sapply(dat[, vars], sd)
stopifnot(all(is.finite(scales)), all(scales > 0),
          nrow(dat) == nrow(fit$data), "2016" %in% levels(fit$data$year_factor))
for (v in vars) stopifnot(isTRUE(all.equal(
  as.numeric((dat[[v]] - centers[v]) / scales[v]),
  as.numeric(fit$data[[v]]), tolerance = 1e-8)))
fields <- dat %>% filter(as.character(FIPS) == args[3]) %>%
  group_by(tile_field_ID) %>%
  summarise(soil = first(nccpi3corn), current = mean(tillage_prop_01),
            historical_median = median(unscaled_yield), .groups = "drop")
stopifnot(nrow(fields) > 0, all(fields$current >= 0 & fields$current <= 1))
b <- fixef(fit, summary = FALSE)
expected <- c("Intercept", vars, "tillage_prop_01:vpdmax_7",
              "tillage_prop_01:nccpi3corn")
stopifnot(all(expected %in% colnames(b)))
# Reject additional non-year fixed effects: the shortcut would omit them.
stopifnot(all(colnames(b) %in% expected | grepl("^year_factor", colnames(b))))
soil_z <- (fields$soil - centers["nccpi3corn"]) / scales["nccpi3corn"]
reference <- mean(fields$historical_median)
stopifnot(is.finite(reference), reference > 0)
summarize_draws <- function(x) {
  c(mean = mean(x), median = median(x), lower_95 = unname(quantile(x, .025)),
    upper_95 = unname(quantile(x, .975)), probability_positive = mean(x > 0))
}
county_rows <- list(); field_rows <- list(); saved_draws <- list()
validation_error <- 0
for (vpd in c(18, 20, 22)) {
  vpd_z <- (vpd - centers["vpdmax_7"]) / scales["vpdmax_7"]
  # High=0 minus Low=1. Year and field random intercept cancel within each draw.
  delta <- -(outer(b[, "tillage_prop_01"] +
                    b[, "tillage_prop_01:vpdmax_7"] * vpd_z,
                  rep(1, nrow(fields))) +
               outer(b[, "tillage_prop_01:nccpi3corn"], soil_z)) /
    scales["tillage_prop_01"]
  # Independently validate against brms for low/middle/high soil fields,
  # including the Current scenario, using identical posterior draw IDs.
  ix <- unique(order(soil_z)[c(1, ceiling(nrow(fields)/2), nrow(fields))])
  nd <- do.call(rbind, lapply(ix, function(i) data.frame(
    tile_field_ID = fields$tile_field_ID[i], nccpi3corn = soil_z[i],
    tillage_prop_01 = (c(0, fields$current[i], 1) - centers["tillage_prop_01"]) /
      scales["tillage_prop_01"], vpdmax_7 = vpd_z,
    year_factor = factor("2016", levels = levels(fit$data$year_factor)))))
  ids <- unique(round(seq(1, nrow(b), length.out = min(200, nrow(b)))))
  ep <- posterior_epred(fit, newdata = nd, draw_ids = ids)
  for (j in seq_along(ix)) {
    k <- (j - 1L) * 3L
    validation_error <- max(validation_error,
      abs(ep[, k+1] - ep[, k+3] - delta[ids, ix[j]]),
      abs(ep[, k+1] - ep[, k+2] - delta[ids, ix[j]] * fields$current[ix[j]]))
  }
  stopifnot(validation_error < 1e-6)
  for (contrast in c("High-Low", "High-Current", "Current-Low")) {
    weights <- switch(contrast, "High-Low" = rep(1, nrow(fields)),
                      "High-Current" = fields$current,
                      "Current-Low" = 1 - fields$current)
    # Average within each draw first, preserving shared coefficient uncertainty.
    draws <- as.vector(delta %*% weights / nrow(fields))
    key <- paste(vpd, contrast, sep = "_")
    saved_draws[[key]] <- draws
    native <- summarize_draws(draws)
    relative <- summarize_draws(100 * draws / reference)
    county_rows[[key]] <- data.frame(FIPS = args[3], vpd = vpd,
      contrast = contrast, fields = nrow(fields), posterior_draws = nrow(b),
      reference_mean_field_historical_median = reference,
      as.list(setNames(native, paste0("native_", names(native)))),
      as.list(setNames(relative, paste0("pct_historical_reference_", names(relative)))))
  }
  fs <- t(apply(delta, 2, summarize_draws))
  field_rows[[as.character(vpd)]] <- data.frame(FIPS = args[3], vpd = vpd,
    tile_field_ID = fields$tile_field_ID, contrast = "High-Low", fs)
}
write_csv(bind_rows(county_rows), file.path(args[4], "county_contrasts.csv"))
write_csv(bind_rows(field_rows), file.path(args[4], "field_high_low_contrasts.csv"))
saveRDS(saved_draws, file.path(args[4], "county_contrast_draws.rds"))
jsonlite::write_json(list(fips = args[3], fields = nrow(fields), draws = nrow(b),
  max_epred_validation_error = validation_error, year = 2016,
  units = "unverified source yield units", weighting = "equal field, not area",
  relative_denominator = "mean of focal fields' historical median yields",
  scaling = list(mean = as.list(centers), sd = as.list(scales))),
  file.path(args[4], "validation.json"), auto_unbox = TRUE, pretty = TRUE)
message("Completed paired contrasts for ", args[3], "; validation error ", validation_error)
