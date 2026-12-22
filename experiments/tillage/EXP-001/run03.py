"""Reuse the exact run01 observations and splits; never resample after filtering."""

import hashlib
import shutil
from pathlib import Path

import pandas as pd

from common import HERE, ROOT, TASKS, C, db, gate, read, require, start


def stage_parent():
    parent = ROOT.parent / C["parent_run"]
    require(parent != ROOT, "Use a fresh run ID")
    prior = read(parent / "validation/input_validation.json")
    require(prior["status"] in ("PASS", "WARN"), "Parent failed validation")
    for name, digest in C["parent_sha256"].items():
        path = parent / "input" / name
        with path.open("rb") as stream:
            require(hashlib.file_digest(stream, "sha256").hexdigest() == digest, name)
        shutil.copyfile(path, Path("raw") / name)
    for name in ("sources.csv", "rotation.md5", "conversion.json"):
        shutil.copyfile(parent / "input" / name, Path("input") / name)
    shutil.copyfile(parent / "execution.json", "input/parent_execution.json")
    shutil.copyfile(HERE / "config.yaml", "config.yaml")
    return {"parent": C["parent_run"], "verified": C["parent_sha256"]}


def select_panel():
    c = db()
    start_year = C["years"][0]
    c.execute(f"""create table parent as select *, yr-{start_year}-unknown_prior as N
        from 'raw/population.parquet'""")
    c.execute(f"""create table valid as select *, D/N as H from parent
        where N >= {C["minimum_history"]} and yr >= {C["first_outcome"]}""")
    # Join on calendar years, never on the preceding corn observation.
    c.execute(f"""create temp view history as select id,yr,
        case when p0 between 0 and 1 and p1 between 0 and 1 and p0+p1>0
        then (p1/(p0+p1)>{C["threshold"]})::int end as low
        from 'raw/history.parquet' """)
    cols, joins = [], []
    for k in range(1, 6):
        joins.append(f"left join history h{k} on h{k}.id=v.id and h{k}.yr=v.yr-{k}")
        cols.extend(
            [
                f"coalesce(h{k}.low,0) as til_1_Tminus{k}",
                f"(h{k}.low is null)::int as til_NA_Tminus{k}",
            ]
        )
    c.execute(f"""create table panel as select v.*, {",".join(cols)}
        from valid v {" ".join(joins)}
        qualify count(*) over(partition by v.id)>={C["minimum_observations"]}
        order by v.id,v.yr""")
    counts = []
    for table in ("parent", "valid", "panel"):
        counts.append(
            c.sql(f"""select '{table}' as step,st,yr,count(*) as n,
            count(distinct id) as fields,count(distinct FIPS) as counties
            from {table} group by all order by st,yr""").df()
        )
    pd.concat(counts).to_csv("input/attrition.csv", index=False)
    c.execute("copy panel to 'input/population.parquet' (format parquet)")
    c.execute("""copy (from 'raw/history.parquet' semi join panel using(id))
        to 'input/history.parquet' (format parquet)""")
    c.execute("""copy (select distinct id,st,fold from parent order by id)
        to 'input/original_folds.parquet' (format parquet)""")
    pd.DataFrame(TASKS, columns=["model", "fold"]).to_csv(
        "input/tasks.csv", index_label="task_id"
    )
    return {"rows": c.sql("select count(*) from panel").fetchone()[0]}


if __name__ == "__main__":
    import runpy

    start()
    gate("sources", stage_parent)
    gate("assembly", select_panel)
    runpy.run_path(str(HERE / "02-validate-model-input.py"), run_name="__main__")
