"""Gaussian maximum likelihood with a field random intercept and county sandwich intervals."""

import numpy as np
import pandas as pd
from scipy.optimize import minimize_scalar
from scipy.stats import t

from common import C, db, read, require


def data(model):
    require(
        read("validation/input_validation.json")["status"] in ("PASS", "WARN"),
        "Input gate",
    )
    d = db().execute("from 'input/population.parquet' order by id, yr").df()
    # Full state-year coding without a global intercept.
    groups = pd.get_dummies(d.st + "_" + d.yr.astype(str), prefix="sy", dtype=float)
    x = pd.concat([groups, d[C["controls"] + C["models"][model]]], axis=1)
    if model == "M4":
        # Same adjustment span as total unknown count plus five flags.
        # This parameterization gives each flag a direct high-tillage reference.
        x["unknown_older"] = d.unknown_prior - d[C["models"]["M4"][6:]].sum(axis=1)
        x = x.drop(columns="unknown_prior")
        require(x.unknown_older.min() >= 0, "Older history")
    return d, x.astype(float)


def fit(d, x):
    # Profile out beta and residual variance. For each field the inverse
    # correlation factor is I - r/(1+n*r) 11', r = field / residual variance.
    ids, fields = pd.factorize(d.id)
    sizes = np.bincount(ids)
    X = x.to_numpy()
    y = d.corn_yield_bu_ac.to_numpy()
    n, k = X.shape
    z = np.column_stack([X, y])
    zz = z.T @ z
    sums = pd.DataFrame(z).groupby(ids).sum().to_numpy()
    by_size = {m: s.T @ s for m in np.unique(sizes) for s in [sums[sizes == m]]}

    def profile(r, final=False):
        A = zz - sum((r / (1 + m * r)) * cross for m, cross in by_size.items())
        beta = np.linalg.solve(A[:k, :k], A[:k, k])
        var = (A[k, k] - A[k, :k] @ beta) / n
        require(var > 0, "Residual variance not positive")
        dev = n * (1 + np.log(2 * np.pi * var)) + np.log1p(sizes * r).sum()
        if final:
            return beta, var, dev, np.linalg.inv(A[:k, :k])
        return dev

    opt = minimize_scalar(
        lambda l: profile(np.exp(l)), bounds=(-18, 16), method="bounded"
    )
    require(opt.success and opt.x < 15.99, "Variance optimization failure")
    r = float(np.exp(opt.x)) if opt.fun < profile(0.0) else 0.0
    beta, var, dev, bread = profile(r, True)
    e = y - X @ beta
    u = np.bincount(ids, weights=e) * r / (1 + sizes * r)
    scores = (
        pd.DataFrame(X * (e - u[ids])[:, None])
        .groupby(d.FIPS.to_numpy())
        .sum()
        .to_numpy()
    )
    g = len(scores)
    require(g > 1, "Need multiple county clusters")
    influence = scores @ bread
    se = np.sqrt((influence**2).sum(axis=0) * g / (g - 1))
    width = t.ppf(0.975, g - 1) * se
    coefs = pd.DataFrame(
        {
            "term": x.columns,
            "estimate": beta,
            "se": se,
            "lower": beta - width,
            "upper": beta + width,
        }
    )
    keys = C["models"]["M4"]
    extras = {}
    if set(keys) <= set(x.columns):
        z = influence[:, x.columns.get_indexer(keys)]
        extras["lag_covariance"] = (z.T @ z * g / (g - 1)).tolist()
    return {
        **extras,
        "coefficients": coefs.to_dict("records"),
        "field_effect": dict(zip(fields, u.tolist())),
        "residual_variance": var,
        "field_variance": var * r,
        "counties": g,
        "n": n,
        "AIC": dev + 2 * (k + 2),
        "BIC": dev + np.log(n) * (k + 2),
    }
