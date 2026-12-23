"""Exploratory crop check, separate from prediction. See README for inputs."""

import argparse
import hashlib
import json
from pathlib import Path

import duckdb


def main():
    p = argparse.ArgumentParser()
    p.add_argument("run", type=Path)
    p.add_argument("tiles", type=Path)
    args = p.parse_args()
    files = sorted(args.tiles.glob("h*.csv"))
    if len(files) != 87:
        raise ValueError(f"Expected 87 CDL tiles, got {len(files)}")
    with open("tiles.sha256", "w") as out:
        for file in files:
            with file.open("rb") as f:
                print(hashlib.file_digest(f, "sha256").hexdigest(), file.name, file=out)
    c = duckdb.connect(config={"threads": 2, "memory_limit": "4GB"})
    c.read_parquet(str(args.run / "input/population.parquet")).create_view("panel")
    c.read_parquet(str(args.run / "input/history.parquet")).create_view("history")
    c.read_csv(str(args.tiles / "h*.csv"), header=True).create_view("cdl")
    c.execute("""create table fields as select distinct id,st,FIPS from panel;
        create table crops as
        select tile||'_'||field_id as id,year as yr,crop_id,crop_share
        from cdl semi join fields on tile||'_'||field_id=fields.id
        where year between 2008 and 2016;
        create table linked as
        select id,yr,st,FIPS,crop_id,crop_share,
        case when crop_id=1 then 'Corn' when crop_id=5 then 'Soybean'
            when crop_id is null or crop_id=0 then 'Unknown crop' else 'Other CDL' end as crop,
        case when p0 between 0 and 1 and p1 between 0 and 1 and p0+p1>0
            then (p1/(p0+p1)>0.5)::int end as low
        from (select * from fields cross join range(2008,2017) y(yr))
        left join history using(id,yr) left join crops using(id,yr)""")
    n, unique, missing = c.sql(
        "select count(*),count(distinct (id,yr)),countif(crop_id is null) from linked"
    ).fetchone()
    if (
        n != unique
        or n != 9 * c.sql("select count(*) from fields").fetchone()[0]
        or missing
    ):
        raise ValueError((n, unique, missing))
    c.execute("copy linked to 'linked.parquet' (format parquet)")
    d = c.sql("from linked order by id,yr").df()

    def rates(df, group, path):
        t = df.groupby(group).agg(
            rows=("id", "size"),
            fields=("id", "nunique"),
            known=("low", "count"),
            low_rate=("low", "mean"),
        )
        t["unknown_rate"] = 1 - t.known / t.rows
        t.to_csv(path)

    rates(d, "crop", "crop_rates.csv")
    rates(d, ["st", "crop"], "state_crop.csv")
    rates(d, ["yr", "crop"], "year_crop.csv")
    rates(d[d.crop_share >= 0.8], "crop", "pure_crop_rates.csv")
    stats = {"rows": n, "missing_keys": missing}
    for label, s in [("all", d), ("share80", d[d.crop_share >= 0.8])]:
        z = s[s.crop.isin(["Corn", "Soybean"])].copy()
        z["missing"] = z.low.isna().astype(float)
        for v in ["low", "missing"]:
            t = z.dropna(subset=[v]).copy()
            t["soy"] = t.crop.eq("Soybean").astype(float)
            means = t.groupby(["id", "crop"])[v].mean().unstack().dropna()
            diff = means.Soybean - means.Corn
            stats[label + "_" + v] = {
                "r": float(t.soy.corr(t[v].astype(float))),
                "paired_fields": len(diff),
                "soy_minus_corn": float(diff.mean()),
                "corn": float(means.Corn.mean()),
                "soy": float(means.Soybean.mean()),
            }
    # Identical corn outcome cohort at all six lags. No repeated field-years in annual rates.
    c.sql("""select p.yr-l.yr as lag_years,crop,count(*) as n,count(low) as known,avg(low) as low_rate,
          avg((low is null)::int) as unknown_rate
          from panel p join linked l on p.id=l.id and p.yr-l.yr between 0 and 5
          where p.yr>=2013 group by all order by 1,2""").df().to_csv(
        "lag_crop.csv", index=False
    )
    c.sql(
        """select crop,count(*) n from panel join linked using(id,yr) group by crop"""
    ).df().to_csv("outcome_crop.csv", index=False)
    print(json.dumps(stats, indent=2))
    Path("summary.json").write_text(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
