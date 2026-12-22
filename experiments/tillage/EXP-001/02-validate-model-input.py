import hashlib

import numpy as np

from common import C, db, gate, read, require, start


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
    x[terms].corr().to_csv("validation/lag_correlations.csv")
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
        "warnings": ["Some prior years are unknown"] if x.unknown_prior.any() else [],
    }


if __name__ == "__main__":
    start()
    gate("input_validation", validate)
