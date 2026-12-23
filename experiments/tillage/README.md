# Tillage experiments

Follow the [shared procedure](../README.md). These defaults apply unless
an experiment documents an override.

- Working convention for the 2005-2016 v2 delivery is 1 = low intensity
  and 0 = high intensity. See `raw.lobell_tillage_rasters_v1` for the
  Figure 7 check and remaining uncertainty about the numeric legend.
  Divide class-1 share by the sum of class-0 and class-1 shares. Missing
  proportions or a zero denominator give unknown. Check raw masks when
  rebuilding and distinguish soybean map evidence from corn validation.
- Classify observed shares above 0.5 as low tillage. Equality counts as high.
  Keep unknown years separate from known high tillage.
- Count prior low-tillage years across crops, excluding the outcome year.
  Record missing prior years and the start of coverage. Zero observed years
  of low tillage does not establish what happened before coverage began.
- Validate each source and the merged panel by crop, state, county and year
  where applicable. Track fields, field-years and counties through joins and
  filters. Check field-year keys, yield units, July VPD units, tillage ranges,
  history coverage and corrected RCI matches. Report exclusions by reason.
- For unseen-field evaluation, keep all years of a field in one fold.
  Use identical assignments across models. Fit preprocessing on training
  data and predict held-out fields without their fitted random effects.

## Experiments

- [EXP-001](EXP-001/README.md) establishes the SCYM corn baseline.
