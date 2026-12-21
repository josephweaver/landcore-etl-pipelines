# Adaptation of RiskModel-HPCC/src/Extended_county_predict.R; fields predicted in batches.
# For the annual tillage model with fixed year effects; Current = field historical mean.
.libPaths(c(
  "/mnt/research/Viens_AgroEco_Lab/r/brms_cmdstanr_env/lib/R/library",
  "/mnt/research/Viens_AgroEco_Lab/RLib4.3.3", .libPaths()
))
library(tidyverse)
library(brms)

#helper functions
# Function to compute upside/downside probabilities.
upside_downside_onefield <- function(posterior_predictions_list,
                                      this_FIPS,
                                      out_dir, 
                                      prefix = "",
                                      fixed_levels = TRUE,
                                      write.out = TRUE) {
  
  covar_df <- posterior_predictions_list$newdata
  posterior_pred <- posterior_predictions_list$posterior_samples
  
  posterior_q <- sort(c(seq(0.05,0.95,0.05), 0.003, 0.01, 0.025, 0.975, 0.99, 0.997))
  
  result_df <- covar_df[, c("FIPS", "tile_field_ID", "tillage_name", "vpd_name",
                            "tillage_prop_01", "vpdmax_7", "field_median_yield",
                            "tillage_prop_01_raw", "vpdmax_7_raw", "year_factor")]
   
  
  ppd_quantiles <- matrix(0, ncol = length(posterior_q), nrow = nrow(result_df))
  pmy_cdf_quantiles <- matrix(0, ncol = length(seq(0.75, 1.25, 0.05)), nrow = nrow(result_df))
  
  for (i in 1:nrow(result_df)) {
    this_samples <- posterior_pred[,i]
    
    ppd_quantiles[i, ] <- as.numeric(quantile(this_samples, probs=posterior_q))
    
    vals<- seq(0.75, 1.25, 0.05)*result_df$field_median_yield[i]
    pmy_cdf_quantiles[i, ] <- ecdf(this_samples)(vals)
    
  }
  ppd_quantiles <- as.data.frame(ppd_quantiles)
  pmy_cdf_quantiles <- as.data.frame(pmy_cdf_quantiles)
  colnames(ppd_quantiles) <- paste0("PPD_", posterior_q)
  colnames(pmy_cdf_quantiles) <- paste0("PMY_CDF_", seq(0.75, 1.25, 0.05))
  
  result_df <- bind_cols(result_df, ppd_quantiles, pmy_cdf_quantiles)
  
  return(result_df)
  # Returns: data frame, each row is field / tillage type / vpd type / 
  # frac. post. below downside / frac post above upside
}



get_preddata_onefield <- function(field, year, county_dat, 
                                 fixed_levels = TRUE,
                                 scaling_factors = NULL,
                                 q_vpdmean_input = NULL, 
                                 q_tillage_input = NULL,
                                 vpd_month) {
  
  if (fixed_levels && is.null(scaling_factors)) {
    stop("In get_newdata_onefield: scaling factors must be provided if fixed_levels == TRUE")
  }
  
  if (fixed_levels) {
    
    tillage_fixed_names <- c("High Til", "Current", "Low Til")
    
    vpd_fixed <- c(18, 20, 22)
    vpd_fixed_names <- c("normal", "somewhat dry", "dry")
    
    this_field <- county_dat %>% 
      filter(tile_field_ID == field)
    if (vpd_month == 7) {
      vpd_fixed_scaled <- (vpd_fixed - scaling_factors[scaling_factors$param == "vpdmax_7", "mean"])/
        scaling_factors[scaling_factors$param == "vpdmax_7", "sd"]
    }
    if (vpd_month != 7) stop("The fitted tillage model uses July VPD (vpdmax_7)")
    tillage_fixed <- c(0, mean(this_field$tillage_prop_01), 1)
    tillage_fixed_scaled <- (tillage_fixed - scaling_factors[scaling_factors$param == "tillage_prop_01", "mean"])/
      scaling_factors[scaling_factors$param == "tillage_prop_01", "sd"]

    nccpi3corn_field_scaled <- (this_field$nccpi3corn[1] - scaling_factors[scaling_factors$param == "nccpi3corn", "mean"])/
      scaling_factors[scaling_factors$param == "nccpi3corn", "sd"]
    
    
    
    this_field_newdata <- data.frame(
      vpdmax_7 = rep(vpd_fixed_scaled, each = length(tillage_fixed_scaled)),
      vpd_name = rep(vpd_fixed_names, each = length(tillage_fixed_scaled)),
      tillage_prop_01 = rep(tillage_fixed_scaled, length(vpd_fixed_scaled)),
      tillage_name = rep(tillage_fixed_names, length(vpd_fixed_scaled)),
      tillage_prop_01_raw = rep(tillage_fixed, length(vpd_fixed_scaled)),
      vpdmax_7_raw = rep(vpd_fixed, each = length(tillage_fixed_scaled)),
      nccpi3corn = rep(nccpi3corn_field_scaled, 9),
      year_factor = factor(rep(as.character(year), 9), levels = levels(county_dat$year_factor)),
      tile_field_ID = rep(field,9), 
      FIPS = rep(this_field$FIPS[1], 9),
      field_median_yield = rep(this_field$field_median_yield[1],9)
    )
  }
  
  return(this_field_newdata)
  
}

args <- commandArgs(trailingOnly=TRUE)
if (!length(args) %in% c(3L, 4L)) stop("Usage: Extended_county_predict_tillage.R DATA_CSV FIT_RDS FIPS [BATCH_FIELDS=32]")
batch_fields <- if (length(args) == 4L) suppressWarnings(as.numeric(args[4])) else 32L
if (!is.finite(batch_fields) || batch_fields < 1 || batch_fields != floor(batch_fields)) {
  stop("BATCH_FIELDS must be a positive integer")
}
set.seed(1234)
dat_path <- args[1]
fit_path <- args[2]

#read in model fit
this_county_fit <- readRDS(file = fit_path) 
# Use the same complete neighborhood rows and scaling as the fitting script.
this_df <- read_csv(dat_path) %>%
  drop_na(unscaled_yield, tile_field_ID, tillage_prop_01, nccpi3corn, vpdmax_7, year)
if (!all(c("tillage_prop_01", "nccpi3corn", "vpdmax_7", "year_factor") %in%
         all.vars(formula(this_county_fit)$formula)) ||
    any(c("mean_tillage_prop_01", "within_tillage_prop_01") %in%
        all.vars(formula(this_county_fit)$formula))) {
  stop("Expected an annual tillage fit with fixed year effects")
}
this_df$year_factor <- factor(as.character(this_df$year),
                             levels = levels(this_county_fit$data$year_factor))
if (!"2016" %in% levels(this_df$year_factor)) stop("Fit lacks prediction year 2016")
this_county_FIPS <- args[3] #also come from controller
this_scaling_factors <- data.frame(
  param = c("tillage_prop_01", "vpdmax_7", "nccpi3corn"),
  mean = c(mean(this_df$tillage_prop_01), 
           mean(this_df$vpdmax_7),
           mean(this_df$nccpi3corn)),
  sd = c(sd(this_df$tillage_prop_01), 
         sd(this_df$vpdmax_7),
         sd(this_df$nccpi3corn)))
if (any(!is.finite(this_scaling_factors$sd) | this_scaling_factors$sd <= 0)) {
  stop("Model predictors must have finite, positive standard deviations")
}
this_county_dat <- this_df %>% filter(FIPS == this_county_FIPS)
if (nrow(this_county_dat) == 0) stop("No fields found for requested FIPS")

this_county_dat <- this_county_dat %>% 
  group_by(tile_field_ID) %>% 
  mutate(field_median_yield = median(unscaled_yield))%>% ungroup()


# Batch fields to amortize brms prediction setup; scenario and summary calculations
# are unchanged. Four repetitions still yield 40,000 predictive samples per scenario.
# Random-number ordering changes with batch size, so CSVs need not be identical.
field_list <- unique(this_county_dat$tile_field_ID)
upside_downside_list = list()
print(length(field_list))
batch_starts <- seq(1L, length(field_list), by = batch_fields)
for(batch_index in seq_along(batch_starts))
{
  first <- batch_starts[batch_index]
  last <- min(first + batch_fields - 1L, length(field_list))
  newdata <- dplyr::bind_rows(lapply(field_list[first:last], function(field_ID) {
    get_preddata_onefield(field = field_ID,
                        year = 2016, 
                        county_dat = this_county_dat, 
                        fixed_levels = TRUE, 
                        vpd_month = 7, 
                        scaling_factors = this_scaling_factors)
  }))
  #posterior_samples_derived <- posterior_predict(this_county_fit, newdata = newdata)
  

  posterior_samples1 <- posterior_predict(this_county_fit, newdata = newdata)
  posterior_samples2 <- posterior_predict(this_county_fit, newdata = newdata)
  posterior_samples3 <- posterior_predict(this_county_fit, newdata = newdata)
  posterior_samples4 <- posterior_predict(this_county_fit, newdata = newdata)
  posterior_samples_combined1 <- rbind(posterior_samples1, posterior_samples2)
  rm(posterior_samples1)
  rm(posterior_samples2)
  posterior_samples_combined2 <- rbind(posterior_samples3, posterior_samples4)
  rm(posterior_samples3)
  rm(posterior_samples4)
  posterior_samples_derived <- rbind(posterior_samples_combined1, posterior_samples_combined2)
  rm(posterior_samples_combined1)
  rm(posterior_samples_combined2)
  posterior_predictions_list <- list(posterior_samples = posterior_samples_derived, 
                                     newdata = newdata)
  rm(posterior_samples_derived)
  this_field_upside_downside <- upside_downside_onefield(posterior_predictions_list, this_FIPS = this_county_FIPS)
  rm(posterior_predictions_list)
  upside_downside_list[[batch_index]]<- this_field_upside_downside
  message("Completed fields ", first, "-", last, " of ", length(field_list))
}
county_upside_downside <- dplyr::bind_rows(upside_downside_list)
print(names(county_upside_downside))
write_csv(county_upside_downside, 
              paste0("extended_predict_tillage_county_upside_downside_", 
                                     this_county_FIPS, ".csv"), append = FALSE)




