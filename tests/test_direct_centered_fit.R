# Rscript tests/test_direct_centered_fit.R [helper_path]
args <- commandArgs(trailingOnly = TRUE)
source(if (length(args)) args[1] else "scripts/model/direct_centered_fit.R")
d <- list(N = 9L, N_1 = 3L, M_1 = 1L, K = 2L, Kc = 1L,
          J_1 = rep(1:3, each = 3), Z_1_1 = rep(1, 9),
          Y = c(2000, 2100, 2200, 2300, 2400, 2500, 2200, 2250, 2300),
          X = cbind(1, rep(c(-1, 0, 1), 3)))
code <- paste("  int prior_only;", "normal_lpdf(Intercept | 2250,500)",
              "student_t_lpdf(sigma | 3, 0, 348.3)",
              "student_t_lpdf(sd_1 | 3, 0, 348.3)",
              "real b_Intercept = Intercept - dot_product(means_X, b);", sep = "\n")
x <- prepare_direct_centered(d, code, 4L)
stopifnot(identical(x, prepare_direct_centered(d, code, 4L)))
stopifnot(max(abs(x$data$Y + x$response_offset - d$Y)) < 1e-10)
stopifnot(identical(x$data$X, d$X), abs(mean(x$data$Y)) < 1e-10)
stopifnot(grepl("student_t_lpdf(sigma | 3, 0, 348.3)", x$code, fixed = TRUE))
stopifnot(grepl("student_t_lpdf(sd_1 | 3, 0, 348.3)", x$code, fixed = TRUE))
stopifnot(grepl("dot_product(means_X, b) + response_offset", x$code, fixed = TRUE))
stopifnot(length(unique(vapply(x$init, function(z) z$Intercept, numeric(1)))) == 4L)
stopifnot(all(vapply(x$init, function(z) identical(dim(z$z_1), c(1L, 3L)), logical(1))))
fails <- function(expr) inherits(tryCatch(force(expr), error = identity), "error")
stopifnot(fails(prepare_direct_centered(d, sub("2250,500", "2250,501", code), 4L)))
stopifnot(fails(prepare_direct_centered(d, paste(code, code), 4L)))
bad <- d; bad$N_2 <- 12L
stopifnot(fails(prepare_direct_centered(bad, code, 4L)))
bad <- d; bad$X[1, 2] <- NA_real_
stopifnot(fails(prepare_direct_centered(bad, code, 4L)))
cat("PASS: response/prior invariance, original-scale intercept, initialization and unsupported-design guards\n")
