# Direct sampling with the September 24 response translation and dispersed starts.
# Build brms priors from ORIGINAL data first: rebuilding after centering can alter
# response-dependent default priors. Returned brms predictions stay in yield units.

replace_stan_once <- function(code, from, to) {
  hits <- gregexpr(from, code, fixed = TRUE)[[1]]
  if (length(hits) != 1L || hits[1] < 0L) {
    stop("Unsupported generated Stan code; expected one occurrence of: ", from)
  }
  sub(from, to, code, fixed = TRUE)
}

prepare_direct_centered <- function(d, code, chains, initialization_seed = 20260924L) {
  if (is.null(d$N_1) || d$M_1 != 1L || !is.null(d$N_2) ||
      any(d$Z_1_1 != 1) || d$N <= d$N_1 || d$N_1 < 2L) {
    stop("Expected repeated observations with one field random intercept")
  }
  d$Y <- as.numeric(d$Y)
  if (any(!is.finite(d$Y)) || any(!is.finite(d$X))) {
    stop("Model response and design must be finite")
  }
  offset <- mean(d$Y)
  code <- replace_stan_once(code, "  int prior_only;",
                           "  real response_offset;\n  int prior_only;")
  code <- replace_stan_once(code, "normal_lpdf(Intercept | 2250,500)",
                           "normal_lpdf(Intercept | 2250 - response_offset,500)")
  # b_Intercept is deliberately restored to original units for brms predictions.
  code <- replace_stan_once(code,
    "real b_Intercept = Intercept - dot_product(means_X, b);",
    paste0("real b_Intercept = Intercept - dot_product(means_X, b) + response_offset;\n",
           "  real original_scale_Intercept = Intercept + response_offset;"))

  Xc <- sweep(d$X[, -1, drop = FALSE], 2, colMeans(d$X[, -1, drop = FALSE]), "-")
  A <- cbind(1, Xc)
  start <- solve(crossprod(A) + diag(1e-6, ncol(A)), crossprod(A, d$Y - offset))
  e <- as.numeric(d$Y - offset - A %*% start)
  field_means <- as.numeric(tapply(e, factor(d$J_1, levels = seq_len(d$N_1)), mean))
  n_field <- tabulate(d$J_1, nbins = d$N_1)
  sigma_start <- max(10, sqrt(sum((e - field_means[d$J_1])^2) / (d$N - d$N_1)))
  sd_start <- max(10, sd(field_means))
  field_start <- field_means * n_field / (n_field + sigma_start^2 / sd_start^2)
  # Preserve the exact four-chain initialization from the successful experiment.
  spread <- if (chains == 4L) c(.7, .9, 1.1, 1.4) else seq(.7, 1.4, length.out = chains)
  intercept_spread <- if (chains == 4L) c(-40, -15, 15, 40) else seq(-40, 40, length.out = chains)
  set.seed(initialization_seed)
  initial <- lapply(seq_len(chains), function(ch) {
    sdfield <- sd_start * rev(spread)[ch]
    list(b = as.numeric(start[-1]) + rnorm(d$Kc, 0, 2),
         Intercept = as.numeric(start[1]) + intercept_spread[ch],
         sigma = sigma_start * spread[ch], sd_1 = c(sdfield),
         z_1 = matrix(field_start / sdfield + rnorm(d$N_1, 0, .05), nrow = 1))
  })
  for (ii in initial) {
    mu <- as.numeric(Xc %*% ii$b) + ii$Intercept + ii$sd_1[1] * ii$z_1[1, d$J_1]
    stopifnot(max(abs((d$Y - (mu + offset)) - ((d$Y - offset) - mu))) < 1e-8)
    stopifnot(abs(dnorm(ii$Intercept + offset, 2250, 500, log = TRUE) -
                  dnorm(ii$Intercept, 2250 - offset, 500, log = TRUE)) < 1e-10)
  }
  d$Y <- d$Y - offset
  d$response_offset <- offset
  list(data = d, code = code, init = initial, response_offset = offset)
}

fit_direct_centered <- function(formula, data, prior, output_dir, chains = 4L,
                                iter_warmup = 1000L, iter_sampling = 2500L,
                                seed = 1234L, adapt_delta = .9) {
  empty <- brms::brm(formula = formula, data = data, family = stats::gaussian(),
                     prior = prior, backend = "cmdstanr", empty = TRUE)
  original_data <- brms::standata(empty)
  original_code <- brms::stancode(empty)
  prepared <- prepare_direct_centered(original_data, original_code, chains)
  writeLines(original_code, file.path(output_dir, "original_model.stan"))
  stan_file <- file.path(output_dir, "direct_centered.stan")
  writeLines(prepared$code, stan_file)
  cmdstanr::write_stan_json(prepared$data, file.path(output_dir, "data.json"))
  for (ch in seq_len(chains)) {
    cmdstanr::write_stan_json(prepared$init[[ch]], file.path(output_dir, paste0("init-", ch, ".json")))
  }
  saveRDS(list(original_data = original_data, formula = formula, prior = empty$prior,
               model_rows = data, prepared = prepared), file.path(output_dir, "design.rds"))
  metadata <- list(sampling_mode = "direct_centered", response_offset = prepared$response_offset,
                   initialization_seed = 20260924L, seed = seed, chains = chains,
                   iter_warmup = iter_warmup, iter_sampling = iter_sampling,
                   adapt_delta = adapt_delta, max_treedepth = 10L,
                   brms_version = as.character(utils::packageVersion("brms")),
                   cmdstanr_version = as.character(utils::packageVersion("cmdstanr")),
                   cmdstan_version = as.character(cmdstanr::cmdstan_version()),
                   note = "Original-data priors preserved; response translated, not scaled. Fresh uninterrupted sampling.")
  jsonlite::write_json(metadata, file.path(output_dir, "sampling_config.json"), auto_unbox = TRUE, pretty = TRUE)
  model <- cmdstanr::cmdstan_model(stan_file, quiet = FALSE)
  fit <- model$sample(data = prepared$data, init = prepared$init, chains = chains,
                      parallel_chains = min(chains, 4L), seed = seed,
                      iter_warmup = iter_warmup, iter_sampling = iter_sampling,
                      adapt_delta = adapt_delta, max_treedepth = 10L,
                      save_warmup = TRUE, refresh = 250L, output_dir = output_dir,
                      output_basename = "samples", sig_figs = 10)
  stopifnot(all(fit$return_codes() == 0L))
  export_direct_centered(fit, empty, original_data, data, metadata, output_dir)
}

# Kept separate so completed chain CSVs can be re-exported after an output-layer
# failure without repeating sampling or treating them as resumable checkpoints.
export_direct_centered <- function(fit, empty, original_data, data, metadata, output_dir) {
  all_summary <- fit$summary()
  sampler <- fit$diagnostic_summary()
  utils::write.csv(all_summary, file.path(output_dir, "all_parameter_summary.csv"), row.names = FALSE)
  utils::write.csv(sampler, file.path(output_dir, "sampler_diagnostics.csv"), row.names = FALSE)

  # Use the same CSV -> stanfit conversion and parameter renaming as brms's
  # CmdStan backend. Test this compatibility boundary against posterior_epred.
  empty$fit <- brms:::read_csv_as_stanfit(fit$output_files())
  empty <- brms:::rename_pars(empty)
  empty$direct_sampling <- metadata
  # draws_matrix subsetting can discard duplicate variable selections. Repeated
  # field IDs are intentional when checking multiple rows from the same field.
  dm <- unclass(posterior::as_draws_matrix(fit$draws()))
  converted <- unclass(posterior::as_draws_matrix(empty))
  stopifnot(nrow(dm) == metadata$chains * metadata$iter_sampling, nrow(converted) == nrow(dm))
  stopifnot(max(abs(dm[, "b_Intercept"] - converted[, "b_Intercept"])) < 1e-7)
  # Verify both coefficient order and field effects in the exported brms object.
  rows <- unique(round(seq(1, nrow(data), length.out = min(20L, nrow(data)))))
  draw_ids <- c(1L, as.integer(nrow(dm) / 2), nrow(dm))
  X <- original_data$X[rows, -1, drop = FALSE]
  B <- dm[draw_ids, paste0("b[", seq_len(original_data$Kc), "]"), drop = FALSE]
  R <- dm[draw_ids, paste0("r_1_1[", original_data$J_1[rows], "]"), drop = FALSE]
  manual <- sweep(B %*% t(X) + R, 1, dm[draw_ids, "b_Intercept"], "+")
  predicted <- brms::posterior_epred(empty, newdata = data[rows, ], draw_ids = draw_ids)
  prediction_error <- max(abs(manual - predicted))
  if (!is.finite(prediction_error) || prediction_error > 1e-6) {
    stop("Original-scale brms prediction compatibility check failed")
  }
  diagnostics <- list(
    max_rhat = max(all_summary$rhat),
    parameters_rhat_over_101 = sum(all_summary$rhat > 1.01, na.rm = TRUE),
    nonfinite_rhat = sum(!is.finite(all_summary$rhat)),
    min_bulk_ess = min(all_summary$ess_bulk), min_tail_ess = min(all_summary$ess_tail),
    num_divergent = sum(sampler$num_divergent),
    num_max_treedepth = sum(sampler$num_max_treedepth), min_ebfmi = min(sampler$ebfmi),
    original_scale_prediction_max_error = prediction_error,
    rhat_ess_screen_pass = all(is.finite(all_summary$rhat)) &&
      all(all_summary$rhat < 1.01) && all(all_summary$ess_bulk >= 100 * metadata$chains) &&
      all(all_summary$ess_tail >= 100 * metadata$chains) &&
      all(sampler$num_divergent == 0) && all(sampler$num_max_treedepth == 0) &&
      all(is.finite(sampler$ebfmi) & sampler$ebfmi > .3)
  )
  jsonlite::write_json(diagnostics, file.path(output_dir, "diagnostics.json"),
                       auto_unbox = TRUE, pretty = TRUE, digits = 10)
  list(fit = empty, diagnostics = diagnostics, response_offset = metadata$response_offset)
}
