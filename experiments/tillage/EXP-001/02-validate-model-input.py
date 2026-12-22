import hashlib

import numpy as np

from common import C, db, gate, read, require, start


def lag_diagnostics(x):
    """Raw associations and multivariable VIFs for the fixed M4 design."""
    import pandas as pd

    terms = C["models"]["M4"]
    indicators = x[terms].astype(float)
    indicators.cov().to_csv("validation/lag_covariance.csv")
    corr = indicators.corr()
    corr.to_csv("validation/lag_correlations.csv")
    pairs = pd.DataFrame(
        [(a, b, corr.loc[a, b]) for i, a in enumerate(terms) for b in terms[i + 1 :]],
        columns=["a", "b", "r"],
    )
    pairs["abs_r"] = pairs.r.abs()
    pairs.sort_values("abs_r", ascending=False).to_csv(
        "validation/lag_pairs.csv", index=False
    )
    rows = []
    for fold in range(C["folds"] + 1):
        d = x.loc[x.fold != fold]
        z = (
            d[terms + [k for k in C["controls"] if k != "unknown_prior"]]
            .astype(float)
            .copy()
        )
        z["unknown_older"] = d.unknown_prior - d[terms[6:]].sum(axis=1)
        # Partial out state-year intercepts before inverting the cross-product.
        # The numerator remains total centered SS, as in ordinary fixed-design VIF.
        w = z - z.groupby([d.st, d.yr]).transform("mean")
        scale = np.linalg.norm(w, axis=0)
        require((scale > 0).all(), f"Constant within state-year in fold {fold}")
        gram = (w / scale).T @ (w / scale)
        require(
            np.linalg.matrix_rank(gram) == len(z.columns), f"Singular M4 fold {fold}"
        )
        vif = np.diag(np.linalg.inv(gram)) * ((z - z.mean()) ** 2).sum() / scale**2
        rows.extend((fold, name, float(vif[name])) for name in z.columns)
    table = pd.DataFrame(rows, columns=["fold", "term", "VIF"])
    table.to_csv("validation/lag_vif.csv", index=False)
    peak = table[table.term.isin(terms)].sort_values("VIF").iloc[-1]
    flags = []
    if pairs.abs_r.max() >= 0.8:
        flags.append("Absolute lag correlation >= 0.8")
    if peak.VIF >= 5:
        flags.append(f"High lag VIF {peak.VIF:.2f} for {peak.term} in fold {peak.fold}")
    return {
        "max_abs_r": float(pairs.abs_r.max()),
        "max_lag_vif": float(peak.VIF),
        "warnings": flags,
    }


def validate():
    require(read("validation/assembly.json")["status"] == "PASS", "Assembly failed")
    x = db().execute("from 'input/population.parquet'").df()
    require(set(x.st) == set(C["states"]), "Missing state")
    require(not x.duplicated(["id", "yr"]).any(), "Duplicate keys")
    require(x.FIPS.str.fullmatch("[0-9]{5}").all(), "Invalid FIPS")
    require(np.isfinite(x.select_dtypes("number")).all().all(), "Nonfinite inputs")
    require(
        np.allclose(x.corn_yield_bu_ac, x.corn_yield_mean * 0.08125590399822066),
        "Corn conversion mismatch",
    )
    require((x.X == (x.p > C["threshold"]).astype(int)).all(), "Threshold")
    require(
        (x.D >= 0).all()
        and (x.unknown_prior >= 0).all()
        and (x.D + x.unknown_prior <= x.yr - C["years"][0]).all(),
        "Impossible history",
    )
    # Cross-check SQL windows against a calendar grid, including absent rows.
    import pandas as pd

    h = db().execute("from 'input/history.parquet'").df().set_index(["id", "yr"])
    lo, hi = C["years"]
    h = h.reindex(
        pd.MultiIndex.from_product(
            [x.id.unique(), range(lo, hi + 1)], names=["id", "yr"]
        )
    )
    valid = h.p0.between(0, 1) & h.p1.between(0, 1) & ((h.p0 + h.p1) > 0)
    low = valid & (h.p1 / (h.p0 + h.p1) > C["threshold"])
    for label, indicator in (("D", low), ("unknown_prior", ~valid)):
        counts = indicator.groupby(level=0).cumsum() - indicator.astype(int)
        expected = counts.reindex(pd.MultiIndex.from_frame(x[["id", "yr"]]))
        require(np.array_equal(x[label], expected.to_numpy()), label + " mismatch")
    require(x.yr.min() >= lo + 5, "Insufficient calendar window")
    for k in range(1, 6):
        keys = pd.MultiIndex.from_arrays([x.id, x.yr - k])
        for label, indicator in [("1", low), ("NA", ~valid)]:
            term = f"til_{label}_Tminus{k}"
            require(np.array_equal(x[term], indicator.reindex(keys).to_numpy()), term)
    terms = C["models"]["M4"] + ["unknown_prior"]
    diagnostics = lag_diagnostics(x)
    x.groupby(["st", "yr"])[terms].mean().to_csv("validation/lag_coverage.csv")
    fields = x.groupby("id")
    require(
        fields.size().min() >= C["minimum_observations"]
        and fields.fold.nunique().max() == 1,
        "Field split or minimum count",
    )
    parent = db().execute("from 'raw/population.parquet'").df()
    n = parent.yr - lo - parent.unknown_prior
    valid = parent[(n >= C["minimum_history"]) & (parent.yr >= C["first_outcome"])]
    expected = valid[
        valid.groupby("id").id.transform("size") >= C["minimum_observations"]
    ]
    require(
        x[parent.columns]
        .reset_index(drop=True)
        .equals(expected.reset_index(drop=True)),
        "Changed parent row or fold",
    )
    require(
        (x.N == x.yr - lo - x.unknown_prior).all()
        and (x.N >= C["minimum_history"]).all(),
        "Invalid N",
    )
    require(np.allclose(x.H, x.D / x.N) and x.H.between(0, 1).all(), "Invalid H")
    if C.get("expected_population"):
        require(
            [len(x), fields.ngroups, x.FIPS.nunique()] == C["expected_population"],
            "Unexpected population",
        )
    for st, g in parent.drop_duplicates("id").groupby("st"):
        require(len(g) <= C["fields_per_state"], "State cap")
        ids = sorted(
            g.id,
            key=lambda i: (
                hashlib.md5(f"{i}:fold:{C['seed']}".encode()).hexdigest(),
                i,
            ),
        )
        require(
            list(g.set_index("id").loc[ids, "fold"])
            == [1 + i % C["folds"] for i in range(len(ids))],
            "Seed check failed",
        )
    require(
        x.groupby(["st", "yr"]).fold.nunique().min() > 1, "Unseen state-year in test"
    )
    require(x.fold.nunique() == C["folds"], "Empty fold")
    x.groupby(["st", "FIPS", "yr"]).agg(
        n=("id", "size"),
        mean_yield=("corn_yield_bu_ac", "mean"),
        low_share=("X", "mean"),
        mean_duration=("D", "mean"),
        mean_valid=("N", "mean"),
        mean_proportion=("H", "mean"),
        mean_unknown=("unknown_prior", "mean"),
    ).to_csv("validation/county_year.csv")
    x.describe().to_csv("validation/distributions.csv")
    return {
        "rows": len(x),
        "fields": fields.ngroups,
        "counties": x.FIPS.nunique(),
        **diagnostics,
        "warnings": diagnostics["warnings"]
        + (["Some prior years are unknown"] if x.unknown_prior.any() else []),
    }


if __name__ == "__main__":
    start()
    gate("input_validation", validate)
