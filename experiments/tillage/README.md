# Tillage experiments

Follow the [shared procedure](../README.md). These defaults apply unless
an experiment documents an override.

- Use the proportion of classified pixels in class 1. Verify the source
  codebook and denominator before interpreting class 1 as low tillage.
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
