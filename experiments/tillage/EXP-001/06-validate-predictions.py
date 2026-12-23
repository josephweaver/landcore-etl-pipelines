import numpy as np

from common import db, gate, require, start, task


def validate():
    c = db()
    p = c.execute(f"from 'predictions/{key}.parquet' order by id,yr").df()
    x = c.execute("from 'input/population.parquet' order by id,yr").df()
    require(
        p[["id", "yr", "FIPS", "corn_yield_bu_ac"]].equals(
            x[["id", "yr", "FIPS", "corn_yield_bu_ac"]]
        ),
        "Keys or outcomes changed",
    )
    require(
        (p.split == (x.fold == fold).map({True: "test", False: "train"})).all(),
        "Split mismatch",
    )
    require(np.isfinite(p.prediction).all(), "Nonfinite prediction")
    low = int((p.prediction < 0).sum())
    return {
        "model": model,
        "fold": fold,
        "n": len(p),
        "minimum": float(p.prediction.min()),
        "maximum": float(p.prediction.max()),
        "warnings": [f"{low} negative predictions"] if low else [],
    }


start()
model, fold, key = task()
gate("predictions_" + key, validate)
