from common import save, start, task
from models import data, fit

start()
model, fold, key = task()
d, x = data(model)
train = d.fold != fold  # Fold 0 fits all fields for inference.
save(f"fits/{key}.json", dict(model=model, fold=fold, **fit(d[train], x[train])))
