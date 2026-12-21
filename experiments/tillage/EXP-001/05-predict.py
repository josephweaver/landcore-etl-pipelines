import pandas as pd

from common import db, read, require, start, task
from models import data

start()
model, fold, key = task()
require(
    read(f"validation/model_{key}.json")["status"] in ("PASS", "WARN"), "Model gate"
)
d, x = data(model)
f = read(f"fits/{key}.json")
b = pd.DataFrame(f["coefficients"]).set_index("term").estimate
pred = d[["id", "FIPS", "yr", "corn_yield_bu_ac"]].copy()
pred["split"] = (d.fold == fold).map({True: "test", False: "train"})
# Conditional for training fields. Unseen fields have zero expected random effect.
pred["prediction"] = x @ b + d.id.map(f["field_effect"]).fillna(0)
conn = db()
conn.from_df(pred).write_parquet(f"predictions/{key}.parquet")
