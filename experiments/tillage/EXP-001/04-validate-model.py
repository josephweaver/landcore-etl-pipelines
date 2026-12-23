import numpy as np
import pandas as pd

from common import C, gate, read, require, start, task
from models import data


def validate():
    f = read(f"fits/{key}.json")
    d, x = data(model)
    b = pd.DataFrame(f["coefficients"])
    require(
        f["model"] == model and f["fold"] == fold and list(b.term) == list(x.columns),
        "Wrong fit",
    )
    if model == "M4":
        cov = np.array(f["lag_covariance"])
        se = b.set_index("term").loc[C["models"]["M4"], "se"].to_numpy()
        require(
            np.allclose(cov.diagonal(), se**2) and np.linalg.eigvalsh(cov).min() > 0,
            "Lag covariance",
        )
    require(f["n"] == int((d.fold != fold).sum()), "Training row count")
    require(
        set(f["field_effect"]) == set(d.id[d.fold != fold]), "Training field mismatch"
    )
    require(
        np.isfinite(b.iloc[:, 1:]).all().all() and (b.se >= 0).all(),
        "Invalid estimates",
    )
    require(f["residual_variance"] > 0 and f["field_variance"] >= 0, "Variance")
    return {
        "model": model,
        "fold": fold,
        "n": f["n"],
        "AIC": f["AIC"],
        "BIC": f["BIC"],
        "warnings": ["Near-zero field variance"] if f["field_variance"] < 1e-6 else [],
    }


start()
model, fold, key = task()
gate("model_" + key, validate)
