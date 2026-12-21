// Gaussian field fixed effects, integrated over unrestricted field intercepts.
// X and Y are orthonormal within-field contrasts, not N demeaned rows.
data {
  int<lower=1> N;
  int<lower=1> K;
  matrix[N, K] X;
  vector[N] Y;
  vector[K] prior_mean;
  vector<lower=0>[K] prior_sd;
  real<lower=0> sigma_prior_scale;
}
parameters {
  vector[K] b;
  real<lower=0> sigma;
}
model {
  target += normal_id_glm_lpdf(Y | X, 0, b, sigma);
  for (k in 1:K) {
    if (prior_sd[k] > 0) b[k] ~ normal(prior_mean[k], prior_sd[k]);
  }
  sigma ~ student_t(3, 0, sigma_prior_scale);
}
