#!/usr/bin/env Rscript
args <- commandArgs(trailingOnly = TRUE)
source(args[1L])
set.seed(20261025L)
fixture <- do.call(rbind, lapply(seq_len(40L), function(i) {
  years <- if (i %% 3L == 0L) 2013:2016 else if (i %% 3L == 1L) 2014:2016 else c(2013, 2015, 2016)
  data.frame(tile_field_ID = paste0("field_", i), year = years, unscaled_yield = rnorm(length(years), 2250, 300),
             nccpi3corn = rep(runif(1L, .3, .9), length(years)), vpdmax_7 = rnorm(length(years), 18, 2),
             tillage_prop_01 = runif(length(years)))
}))
design <- prepare_field_effect_design(fixture, "tillage_prop_01")
contrast <- field_contrasts(design)
stopifnot(max(abs(design$W + design$B - design$X)) < 1e-12,
          identical(design$invariant, "nccpi"),
          all(c("within_exposure_nccpi", "within_exposure_vpd", "between_exposure_vpd") %in% names(design$wb)))
# The product's within component is not generally the product of component-wise deviations.
stopifnot(max(abs(design$W[, "exposure_vpd"] - design$W[, "exposure"] * design$W[, "vpd"])) > .1)
full <- cbind(model.matrix(~ 0 + design$field), design$X[, design$varying])
explicit_fit <- lm.fit(full, fixture$unscaled_yield)
contrast_fit <- lm.fit(contrast$X, contrast$y)
stopifnot(max(abs(tail(explicit_fit$coefficients, length(design$varying)) - contrast_fit$coefficients)) < 1e-8,
          abs(sum(explicit_fit$residuals^2) - sum(contrast_fit$residuals^2)) < 1e-6,
          nrow(contrast$X) - ncol(contrast$X) == nrow(full) - ncol(full))
# Arbitrary permanent field productivity shifts must not change the within estimate.
shifted <- fixture
shifted$unscaled_yield <- shifted$unscaled_yield + (as.integer(design$field)^2)*100
shifted_contrast <- field_contrasts(prepare_field_effect_design(shifted, "tillage_prop_01"))
stopifnot(max(abs(qr.solve(shifted_contrast$X, shifted_contrast$y) - contrast_fit$coefficients)) < 1e-7)
duplicate <- rbind(fixture, fixture[1L, ])
stopifnot(inherits(try(prepare_field_effect_design(duplicate, "tillage_prop_01"), silent = TRUE), "try-error"))
cat("PASS: interaction decomposition, unrestricted field-effect equivalence, residual degrees of freedom, field-shift invariance, duplicate rejection\n")
