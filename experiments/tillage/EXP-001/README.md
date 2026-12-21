# EXP-001 | Corn tillage baseline

Establish a SCYM corn baseline for comparison with later models. Follow the [tillage defaults](../README.md).

Does the number of prior low-tillage years improve SCYM corn yield predictions beyond current tillage alone?

- **Current tillage** $X_{it}=1$ when `tillage_prop_01 > 0.5` and $0$ otherwise for observed years.
- **Prior exposure** $D_{it}=\sum_{j<t} X_{ij}$ counts all observed low-tillage years across crops, with equal weight. Track unknown prior years separately.

Fit three models with July VPD, NCCPI, corrected RCI, state-year effects and a field random intercept. M0 uses these controls alone. M1 adds $X_{it}$. M2 adds $D_{it}$ to M1.

Use five field-level folds with seed 1234. Report training and test RMSE and MAE on identical splits across models. Report tillage coefficients with 95% confidence intervals.
