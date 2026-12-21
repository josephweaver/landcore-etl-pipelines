# Shared design for the controlled comparison of field-effect specifications.
# Decompose the FULL original regression design, including interaction products
# and year indicators. This avoids mixing within and between interaction effects.
prepare_field_effect_design <- function(d, exposure) {
  required <- c("tile_field_ID", "year", "unscaled_yield", "nccpi3corn", "vpdmax_7", exposure)
  stopifnot(all(required %in% names(d)), !anyDuplicated(d[c("tile_field_ID", "year")]))
  numeric_columns <- setdiff(required, "tile_field_ID")
  stopifnot(all(vapply(d[numeric_columns], function(x) all(is.finite(x)), logical(1))))
  field <- factor(d$tile_field_ID, levels = sort(unique(d$tile_field_ID)))
  group <- as.integer(field)
  counts <- tabulate(group)
  stopifnot(all(counts >= 2L), 2016L %in% d$year)
  raw <- data.frame(exposure = d[[exposure]], nccpi = d$nccpi3corn, vpd = d$vpdmax_7)
  centers <- vapply(raw, mean, numeric(1))
  scales <- vapply(raw, sd, numeric(1))
  stopifnot(all(scales > 0))
  z <- sweep(sweep(as.matrix(raw), 2L, centers, "-"), 2L, scales, "/")
  X <- cbind(z, exposure_vpd = z[, "exposure"] * z[, "vpd"],
             exposure_nccpi = z[, "exposure"] * z[, "nccpi"])
  for (year in sort(setdiff(unique(d$year), 2016L))) {
    X <- cbind(X, as.numeric(d$year == year))
    colnames(X)[ncol(X)] <- paste0("year_", year)
  }
  field_means <- rowsum(X, group, reorder = FALSE)[as.character(seq_along(counts)), , drop = FALSE] / counts
  B <- field_means[group, , drop = FALSE]
  W <- X - B
  varying <- colnames(X)[apply(abs(W), 2L, max) > 1e-10]
  invariant <- setdiff(colnames(X), varying)
  stopifnot(identical(invariant, "nccpi"), max(abs(W + B - X)) < 1e-10)
  # Unbalanced observation patterns can make means of year indicators redundant
  # with the intercept. Retain a full-rank basis for the same between-column span.
  between_qr <- qr(cbind(Intercept = 1, B), tol = 1e-10)
  between_kept <- colnames(X)[sort(setdiff(between_qr$pivot[seq_len(between_qr$rank)], 1L)) - 1L]
  between_dropped <- setdiff(colnames(X), between_kept)
  stopifnot(all(grepl("^year_", between_dropped)))
  wb <- data.frame(unscaled_yield = d$unscaled_yield, tile_field_ID = field)
  for (term in varying) wb[[paste0("within_", term)]] <- W[, term]
  for (term in between_kept) wb[[paste0("between_", term)]] <- B[, term]
  wb_X <- model.matrix(~ ., wb[setdiff(names(wb), c("unscaled_yield", "tile_field_ID"))])
  stopifnot(qr(wb_X)$rank == ncol(wb_X))
  list(rows = d, field = field, group = group, counts = counts, X = X, W = W, B = B,
       field_means = field_means, varying = varying, invariant = invariant,
       wb = wb, centers = centers, scales = scales, redundant_between_columns = between_dropped)
}

# An orthonormal Helmert basis removes one unrestricted intercept per field.
# Unlike simply demeaning and treating N rows as independent, this has N-G
# independent Gaussian observations and the correct likelihood for sigma.
field_contrasts <- function(design) {
  X <- design$X[, design$varying, drop = FALSE]
  y <- design$rows$unscaled_yield
  parts <- lapply(split(seq_along(y), design$group), function(ii) {
    H <- contr.helmert(length(ii))
    H <- sweep(H, 2L, sqrt(colSums(H^2)), "/")
    stopifnot(max(abs(crossprod(H) - diag(ncol(H)))) < 1e-12,
              max(abs(colSums(H))) < 1e-12)
    list(X = crossprod(H, X[ii, , drop = FALSE]), y = as.numeric(crossprod(H, y[ii] - mean(y[ii]))))
  })
  Xq <- do.call(rbind, lapply(parts, `[[`, "X"))
  yq <- unlist(lapply(parts, `[[`, "y"), use.names = FALSE)
  stopifnot(nrow(Xq) == nrow(X) - length(design$counts), qr(Xq)$rank == ncol(Xq))
  W <- design$W[, design$varying, drop = FALSE]
  yc <- y - as.numeric(rowsum(y, design$group)[as.character(design$group), 1L] / design$counts[design$group])
  error <- max(abs(crossprod(Xq) - crossprod(W)), abs(crossprod(Xq, yq) - crossprod(W, yc)),
               abs(sum(yq^2) - sum(yc^2)))
  stopifnot(error < 1e-6)
  list(X = Xq, y = yq, gram_check_error = error)
}

field_effect_prior <- function(term, scales) {
  base <- sub("^(within|between)_", "", term)
  multiplier <- c(exposure = 26, nccpi = 1150, vpd = -20)
  if (base %in% names(multiplier)) {
    mu <- unname(multiplier[base] * scales[base])
    return(c(mean = mu, sd = abs(mu)))
  }
  c(mean = 0, sd = 0) # Original interactions and year indicators have flat priors.
}
