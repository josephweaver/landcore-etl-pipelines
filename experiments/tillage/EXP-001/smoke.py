"""Exercise input, fit and comparison stages without touching Drive or Slurm."""

import os
import runpy
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from common import HERE, TASKS, C, db, read, save


def stage(i, tid=None):
    src = next(HERE.glob(f"{i:02d}-*.py"))
    sys.argv = [str(src)] + ([] if tid is None else ["--task-id", str(tid)])
    runpy.run_path(str(src), run_name="__main__")


def test_io(raw):
    import hashlib
    import zipfile
    from unittest.mock import patch

    import yaml

    from common import SOURCES

    cat = Path("catalog/datasets/stage")
    cat.mkdir(parents=True)
    os.environ["EXP_CATALOG"] = str(Path("catalog").resolve())
    z = raw / "inputs.zip"
    with zipfile.ZipFile(z, "w") as out:
        for p in raw.glob("*.csv"):
            out.write(p, p.name)

    def md(p):
        return hashlib.md5(p.read_bytes()).hexdigest()

    for key, ds in SOURCES.items():
        path = cat / (ds + ".yml")
        if key == "rotation":
            p = raw / "rotation/test.rci.csv"
            data = (p.name + ";" + md(p) + chr(10)).encode()
            info = {"files": 1, "manifest_sha256": hashlib.sha256(data).hexdigest()}
        elif key == "corn_panel":
            p = raw / "scym_corn.with_rci.parquet"
            info = {"file": p.name, "md5": md(p)}
        else:
            p = raw / (
                "yanroy_tile_field_fips.csv"
                if key == "geography"
                else "lobell_tillage_field_year.raw.csv"
            )
            info = {
                "member": p.name,
                "member_md5": md(p),
                "sha256": hashlib.sha256(z.read_bytes()).hexdigest(),
            }
            p.unlink()
        rep = {"uri": "landcore-drive://Data/ETL/inputs.zip", "details": info}
        path.write_text(
            yaml.safe_dump(
                {
                    "dataset_id": ds,
                    "representations": [rep],
                    "derived_fields": [read("input/conversion.json")],
                }
            )
        )
    with patch("subprocess.run") as fake:
        stage(0)
        assert fake.call_count == 3
        bad = raw / "rotation/bad.rci.csv"
        bad.write_text("unexpected file")
        try:
            stage(0)
        except ValueError as err:
            assert "tile count" in str(err)
        else:
            raise AssertionError("Accepted an unexpected RCI file")
        bad.unlink()
        stage(0)


def test():
    raw = Path("raw")
    (raw / "rotation").mkdir(parents=True)

    save("validation/sources.json", {"status": "PASS"})
    save(
        "input/conversion.json",
        {
            "harvest_index": 0.51,
            "kg_per_metric_ton": 1000,
            "biomass_scale": 100,
            "kg_per_bushel": 25.4,
            "acres_per_hectare": 2.47105,
        },
    )
    rng = np.random.default_rng(1234)
    geo = []
    corn = []
    history = []
    rotation = []
    for st in C["states"]:
        for i in range(25):
            tile = "t" + st
            geo.append((tile, i, st + f"{i % 8 + 1:03d}"))
            u = rng.normal(0, 8)
            duration = 0
            for year in range(2005, 2013):
                p = rng.choice([0.0, 0.5, 1.0, 1.0, np.nan])
                if i == 0:
                    if year == 2006:
                        continue
                    p = 1.0 if year == 2005 else 0.5
                history.append((tile, i, year, 1 - p, p))
                if year != 2005:
                    vpd = rng.uniform(10, 30)
                    val = (
                        150 + u + duration * 4 - 5 * (p > 0.5) + rng.normal(0, 4)
                    ) / 0.081255904
                    corn.append((tile, i, year, val, vpd, "test", rng.random(), 999))
                    rotation.append((tile, i, year, rng.uniform(1, 5)))
                duration += int(p > 0.5)
    pd.DataFrame(geo, columns=["tile_coord", "field_id", "FIPS"]).to_csv(
        raw / "yanroy_tile_field_fips.csv", index=False
    )
    pd.DataFrame(
        history,
        columns=["tile_coord", "field_id", "year", "tillage_0_prop", "tillage_1_prop"],
    ).to_csv(raw / "lobell_tillage_field_year.raw.csv", index=False)
    pd.DataFrame(rotation, columns=["tile", "field_id", "T_year", "RCI"]).to_csv(
        raw / "rotation/test.rci.csv", index=False
    )
    conn = db()
    conn.from_df(
        pd.DataFrame(
            corn,
            columns=[
                "tile_coord",
                "field_ID",
                "year",
                "corn_yield_mean",
                "vpdmax_7",
                "vpdmax_7_source",
                "nccpi3corn",
                "annual_RCI",
            ],
        )
    ).write_parquet(str(raw / "scym_corn.with_rci.parquet"))
    conn.close()
    test_io(raw)
    stage(1)
    c = db()
    assert c.execute(
        "select D,unknown_prior,X from 'input/population.parquet' where id='t17_0' and yr=2007"
    ).fetchone() == (1, 1, 0)
    assert (
        c.execute("select max(annual_rci) from 'input/population.parquet'").fetchone()[
            0
        ]
        < 6
    )
    c.close()
    import shutil

    from run03 import select_panel

    for name in ("population.parquet", "history.parquet"):
        shutil.copyfile(Path("input") / name, Path("raw") / name)
    C.pop("expected_population", None)
    select_panel()
    # 2006 is missing, 2005 was low, and 2007-2010 were high.
    conn = db()
    assert conn.sql(
        "select X,til_1_Tminus5,til_NA_Tminus4,til_1_Tminus4,til_1_Tminus3 from 'input/population.parquet' where id='t17_0' and yr=2010"
    ).fetchone() == (0, 1, 1, 0, 0)
    conn.close()
    stage(2)
    assert pd.read_csv("validation/lag_pairs.csv").shape[0] == 55
    assert pd.read_csv("validation/lag_covariance.csv", index_col=0).shape == (11, 11)
    assert pd.read_csv("validation/lag_vif.csv").VIF.min() >= 1 - 1e-8
    for j in range(len(TASKS)):
        for i in range(3, 7):
            stage(i, j)
    b = {r["term"]: r["estimate"] for r in read("fits/M2-0.json")["coefficients"]}
    assert abs(b["D"] - 4) < 1 and abs(b["X"] + 5) < 1, b
    stage(7)
    from unittest.mock import patch

    save("execution.json", {"run_id": "synthetic"})
    with patch("subprocess.run") as fake:
        stage(8)
        assert [x.args[0][1] for x in fake.call_args_list] == ["copy", "check"]
    assert "results/report.pdf" in read("manifest.json")["artifacts"]
    print("Intentional bad rotation inventory rejected.")
    print("Synthetic checks passed", b["D"], b["X"])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        import common

        common.ROOT = Path(tmp).resolve()
        try:
            common.start()
            test()
        finally:
            os.chdir(HERE)
