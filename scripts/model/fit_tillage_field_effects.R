#!/usr/bin/env Rscript
args <- commandArgs(trailingOnly = TRUE)
stopifnot(length(args) == 3L)
root <- normalizePath(args[1L], mustWork = TRUE)
specification <- match.arg(args[2L], c("within_between", "field_fixed"))
label <- match.arg(args[3L], c("annual", "T1", "T3", "T5", "T8"))
script_dir <- dirname(normalizePath(sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[1L])))
.libPaths(c("/mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/lib/R/library",
            "/mnt/research/Viens_AgroEco_Lab/RLib4.3.3", .libPaths()))
suppressPackageStartupMessages({library(brms); library(cmdstanr); library(posterior); library(jsonlite)})
source(file.path(script_dir, "field_effect_design.R"))
manifest <- fromJSON(file.path(root, "comparison_manifest.json"), simplifyVector = FALSE)
predictor <- manifest$predictors[[label]]
out <- file.path(root, "fits", specification, label)
dir.create(out, recursive = TRUE, showWarnings = FALSE)
if (length(list.files(out, all.files = TRUE, no.. = TRUE))) stop("Refusing existing fit outputs: ", out)
write_json(list(status = "running", specification = specification, label = label),
           file.path(out, "status.json"), auto_unbox = TRUE, pretty = TRUE)
main <- function() {
  d <- read.csv(file.path(root, "inputs", "common_cohort.csv"), stringsAsFactors = FALSE)
  stopifnot(nrow(d) == manifest$row_count, length(unique(d$tile_field_ID)) == manifest$field_count)
  design <- prepare_field_effect_design(d, predictor)
  mapping <- data.frame(term = colnames(design$X),
                        within_fraction_total_ss = colSums(design$W^2) / colSums(sweep(design$X, 2, colMeans(design$X))^2))
  write.csv(mapping, file.path(out, "variation.csv"), row.names = FALSE)
  scaling <- data.frame(term = names(design$scales), mean = design$centers, sd = design$scales)
  write.csv(scaling, file.path(out, "scaling.csv"), row.names = FALSE)
  writeLines(capture.output(sessionInfo()), file.path(out, "runtime_session.txt"))
  metadata <- list(specification = specification, label = label, source_predictor = predictor,
                   row_count = nrow(d), field_count = length(design$counts), year_reference = 2016L,
                   chains = 4L, iter_warmup = 1000L, iter_sampling = 2500L, seed = 1234L,
                   adapt_delta = .90, max_treedepth = 10L,
                   field_constant_terms = design$invariant,
                   redundant_between_columns = design$redundant_between_columns,
                   r_version = as.character(getRversion()), library_paths = .libPaths(),
                   package_versions = as.list(vapply(c("brms", "cmdstanr", "posterior", "jsonlite"),
                                                     function(p) as.character(packageVersion(p)), character(1))),
                   note = "Same original globally standardized exposure, covariates, interaction products, cohort and slope-prior rules.")
  if (specification == "within_between") {
    source(file.path(script_dir, "direct_centered_fit.R"))
    terms <- setdiff(names(design$wb), c("unscaled_yield", "tile_field_ID"))
    formula <- brms::bf(as.formula(paste("unscaled_yield ~", paste(c(terms, "(1|tile_field_ID)"), collapse = "+"))))
    prior <- brms::prior_string("normal(2250,500)", class = "Intercept")
    for (term in terms) {
      p <- field_effect_prior(term, design$scales)
      if (p["sd"] > 0) prior <- prior + brms::prior_string(
        sprintf("normal(%.17g,%.17g)", p["mean"], p["sd"]), class = "b", coef = term)
    }
    result <- fit_direct_centered(formula, design$wb, prior, out, 4L, 1000L, 2500L, 1234L, .90)
    saveRDS(result$fit, file.path(out, "output_model.rds"))
    estimates <- as.data.frame(brms::fixef(result$fit))
    estimates$term <- rownames(estimates)
    estimates <- estimates[, c("term", "Estimate", "Est.Error", "Q2.5", "Q97.5")]
    diagnostics <- result$diagnostics
    metadata$formula <- paste(deparse(formula$formula), collapse = " ")
    metadata$design_rank <- length(terms) + 1L # Full rank checked in prepare_field_effect_design.
  } else {
    contrast <- field_contrasts(design)
    terms <- colnames(contrast$X)
    priors <- vapply(terms, field_effect_prior, c(mean = 0, sd = 0), scales = design$scales)
    reference_stan <- readLines(file.path(root, "baseline", label, "original_model.stan"))
    sigma_line <- grep("student_t_lpdf(sigma", reference_stan, fixed = TRUE, value = TRUE)
    sigma_scale <- as.numeric(sub(".*student_t_lpdf\\(sigma \\| 3, 0, ([0-9.eE+-]+)\\).*", "\\1", sigma_line))
    stopifnot(length(sigma_scale) == 1L, is.finite(sigma_scale), sigma_scale > 0)
    stan_data <- list(N = nrow(contrast$X), K = ncol(contrast$X), X = unname(contrast$X), Y = contrast$y,
                      prior_mean = unname(priors["mean", ]), prior_sd = unname(priors["sd", ]), sigma_prior_scale = sigma_scale)
    write_stan_json(stan_data, file.path(out, "data.json"))
    saveRDS(list(design = design, contrast = contrast, prior = priors), file.path(out, "design.rds"))
    stan_path <- file.path(out, "field_fixed_contrasts.stan")
    file.copy(file.path(script_dir, "field_fixed_contrasts.stan"), stan_path)
    model <- cmdstan_model(stan_path)
    ols <- qr.solve(contrast$X, contrast$y)
    sigma_start <- sqrt(sum((contrast$y - contrast$X %*% ols)^2) / (nrow(contrast$X) - ncol(contrast$X)))
    set.seed(20260924L)
    init <- lapply(c(.7, .9, 1.1, 1.4), function(s) list(b = as.numeric(ols) + rnorm(length(ols), 0, 2), sigma = sigma_start*s))
    fit <- model$sample(data = stan_data, init = init, chains = 4L, parallel_chains = 4L,
                       seed = 1234L, iter_warmup = 1000L, iter_sampling = 2500L, adapt_delta = .90,
                       max_treedepth = 10L, save_warmup = TRUE, refresh = 250L,
                       output_dir = out, output_basename = "samples", sig_figs = 10)
    stopifnot(all(fit$return_codes() == 0L))
    all_summary <- fit$summary()
    sampler <- fit$diagnostic_summary()
    write.csv(all_summary, file.path(out, "all_parameter_summary.csv"), row.names = FALSE)
    write.csv(sampler, file.path(out, "sampler_diagnostics.csv"), row.names = FALSE)
    draws <- unclass(posterior::as_draws_matrix(fit$draws(variables = "b")))
    estimates <- data.frame(term = terms, Estimate = colMeans(draws), Est.Error = apply(draws, 2, sd),
                            Q2.5 = apply(draws, 2, quantile, .025), Q97.5 = apply(draws, 2, quantile, .975))
    original_scale_error <- 0
    for (draw_id in c(1L, 5000L, 10000L)) {
      beta <- draws[draw_id, ]
      residual <- as.numeric(d$unscaled_yield - design$X[, terms, drop = FALSE] %*% beta)
      alpha <- as.numeric(rowsum(residual, design$group)[as.character(seq_along(design$counts)), 1L] / design$counts)
      e_original <- residual - alpha[design$group]
      e_contrast <- as.numeric(contrast$y - contrast$X %*% beta)
      original_scale_error <- max(original_scale_error, abs(sum(e_original^2) - sum(e_contrast^2)))
    }
    stopifnot(original_scale_error < 1e-5, nrow(draws) == 10000L)
    diagnostics <- list(max_rhat = max(all_summary$rhat), nonfinite_rhat = sum(!is.finite(all_summary$rhat)),
                        min_bulk_ess = min(all_summary$ess_bulk), min_tail_ess = min(all_summary$ess_tail),
                        num_divergent = sum(sampler$num_divergent), num_max_treedepth = sum(sampler$num_max_treedepth),
                        min_ebfmi = min(sampler$ebfmi), original_scale_ssr_max_error = original_scale_error,
                        contrast_gram_max_error = contrast$gram_check_error)
    diagnostics$rhat_ess_screen_pass <- all(is.finite(all_summary$rhat)) && all(all_summary$rhat < 1.01) &&
      all(all_summary$ess_bulk >= 400) && all(all_summary$ess_tail >= 400) &&
      all(sampler$num_divergent == 0) && all(sampler$num_max_treedepth == 0) &&
      all(is.finite(sampler$ebfmi) & sampler$ebfmi > .3)
    write_json(diagnostics, file.path(out, "diagnostics.json"), auto_unbox = TRUE, pretty = TRUE, digits = 16)
    fit$save_object(file.path(out, "cmdstan_fit.rds"))
    metadata$contrast_rows <- nrow(contrast$X)
    metadata$design_rank <- qr(contrast$X)$rank
    metadata$formula <- "yield ~ exposure * VPD + exposure * NCCPI + year + unrestricted field intercepts; NCCPI main absorbed"
    metadata$intercept_prior <- "Flat field intercepts integrated exactly using orthonormal within-field contrasts"
    metadata$sigma_prior_scale <- sigma_scale
    metadata$prediction_note <- "Original-scale residual sum of squares checked against the full field-intercept model; not a brms export."
  }
  write.csv(estimates, file.path(out, "coefficients.csv"), row.names = FALSE)
  metadata$diagnostics <- diagnostics
  metadata$status <- "process complete."
  metadata$passed <- isTRUE(diagnostics$rhat_ess_screen_pass)
  write_json(metadata, file.path(out, "fit_summary.json"), auto_unbox = TRUE, pretty = TRUE, digits = 16)
  write_json(list(status = "process complete.", passed = metadata$passed), file.path(out, "status.json"), auto_unbox = TRUE)
  if (!metadata$passed) stop("Fit completed but failed convergence screen")
}
tryCatch(main(), error = function(e) {
  write_json(list(status = "failed", error = conditionMessage(e)), file.path(out, "status.json"), auto_unbox = TRUE, pretty = TRUE)
  stop(e)
})
