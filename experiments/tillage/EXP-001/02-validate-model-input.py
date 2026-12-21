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
    fields = x.groupby("id")
    require(
        fields.size().min() >= C["minimum_observations"]
        and fields.fold.nunique().max() == 1,
        "Field split or minimum count",
    )
    for st, g in x.drop_duplicates("id").groupby("st"):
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
