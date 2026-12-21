"""Build one common sample. History uses all calendar years before yield filtering."""

import pandas as pd

from common import TASKS, C, db, gate, read, require, start


def build():
    require(read("validation/sources.json")["status"] == "PASS", "Unverified sources")
    c = db()
    q = c.execute
    lo, hi = C["years"]
    a = read("input/conversion.json")
    factor = (
        a["harvest_index"]
        * a["kg_per_metric_ton"]
        / (a["biomass_scale"] * a["kg_per_bushel"] * a["acres_per_hectare"])
    )
    states = ",".join("'" + s + "'" for s in C["states"])
    q("""create table geo as select concat(tile_coord,'_',field_id) id,
          FIPS, left(FIPS,2) st from read_csv('raw/yanroy_tile_field_fips.csv',
          types={'FIPS':'VARCHAR'}) """)
    require(
        q("select count(*)=count(distinct id) from geo").fetchone()[0],
        "Duplicate county mapping",
    )
    defs = {
        "corn": """select concat(tile_coord,'_',field_ID) id, year yr,
            corn_yield_mean, vpdmax_7/10.0 vpd_kpa, vpdmax_7_source, nccpi3corn nccpi
            from 'raw/scym_corn.with_rci.parquet'""",
        "management": """select concat(tile_coord,'_',field_id) id, year yr,
            tillage_0_prop p0, tillage_1_prop p1
            from read_csv('raw/lobell_tillage_field_year.raw.csv')""",
        "rotation": """select concat(tile,'_',field_id) id, T_year yr, RCI annual_rci
            from read_csv('raw/rotation/*.rci.csv')""",
    }
    groups = []
    joins = []
    for name, sql in defs.items():
        q(f"""create or replace table source_panel as select * from ({sql}) left join geo using(id)
              where yr between {lo} and {hi}""")
        joins.append(
            q(f"""select '{name}' as dataset, yr, count(*) as total,
            count(*) filter(where FIPS is null) unmapped,
            count(*) filter(where st in ({states})) in_scope
            from source_panel group by yr""").df()
        )
        q(f"create table {name} as select * from source_panel where st in ({states})")
        q("drop table source_panel")
        stats = q(f"""select '{name}' as dataset,st,FIPS,yr,count(*) n,
                    count(distinct id) fields from {name} group by all""").df()
        groups.append(stats)
        require((stats.n == stats.fields).all(), "Duplicate field-year in " + name)
    q(f"""create table history as
        with shares as (select id,yr,case when p0 between 0 and 1 and p1 between 0 and 1
          then p1/nullif(p0+p1,0) end as p from management),
        classified as (select *,cast(p>{C["threshold"]} as integer) X from shares)
        select *, coalesce(sum(X) over prior_years,0)::integer D,
          (yr-{lo}-count(X) over prior_years)::integer unknown_prior
        from classified window prior_years as
          (partition by id order by yr rows between unbounded preceding and 1 preceding)""")
    q(f"""create table panel as select c.*,p,X,D,unknown_prior,r.annual_rci,
        corn_yield_mean*{factor} corn_yield_bu_ac
        from corn c left join history using(id,yr)
        left join rotation r using(id,yr)""")
    checks = {
        "corn": "true",
        "valid_yield": "isfinite(corn_yield_mean) and corn_yield_mean>=0",
        "weather_soil": "vpd_kpa>0 and vpd_kpa<10 and isfinite(nccpi)",
        "classified": "X is not null",
        "corrected_rci": "isfinite(annual_rci)",
    }
    keep = "true"
    counts = []
    for label, clause in checks.items():
        keep += " and " + clause
        counts.append(
            q(f"""select '{label}' as step,st,yr,count(*) n,count(distinct id) fields,
            count(distinct FIPS) counties from panel where {keep} group by all""").df()
        )
    q(f"""create table eligible as
        select st,id from panel where {keep} group by st,id
        having count(*) >= {C["minimum_observations"]}""")
    counts.append(
        q(f"""select 'eligible' as step,st,yr,count(*) n,count(distinct id) fields,
        count(distinct FIPS) counties from panel join eligible using(st,id)
        where {keep} group by all""").df()
    )
    q(f"""create table sampled as with chosen as (select * from eligible qualify row_number() over
        (partition by st order by md5(id||':sample:{C["seed"]}'),id)<={C["fields_per_state"]})
        select *, 1+(row_number() over(partition by st order by
        md5(id||':fold:{C["seed"]}'),id)-1)%{C["folds"]} fold from chosen""")
    q(f"""create table final as select * from panel join sampled using(st,id)
          where {keep} order by id,yr""")
    counts.append(
        q("""select 'sample' as step,st,yr,count(*) n,count(distinct id) fields,
                     count(distinct FIPS) counties from final group by all""").df()
    )
    pd.concat(counts).to_csv("input/attrition.csv", index=False)
    groups.append(
        q(
            f"select 'geography' dataset,st,FIPS,count(*) n,count(distinct id) fields from geo where st in ({states}) group by all"
        ).df()
    )
    pd.concat(joins).to_csv("input/geography_joins.csv", index=False)
    pd.concat(groups).to_csv("input/source_groups.csv", index=False)
    q("""copy (select id, yr, p0, p1 from management join sampled using(id,st)
        order by id,yr) to 'input/history.parquet' (format parquet)""")
    q("""copy (select st,yr,vpdmax_7_source,count(*) n,median(vpd_kpa) median_kpa,
       count(*)-count(X) unknown_current,count(*)-count(annual_rci) missing_rci,
       count(*)-count(corn_yield_mean) missing_yield,count(*)-count(nccpi) missing_soil
       from panel group by all) to 'input/coverage.csv' (header)""")
    q("copy final to 'input/population.parquet' (format parquet)")
    pd.DataFrame(TASKS, columns=["model", "fold"]).to_csv(
        "input/tasks.csv", index_label="task_id"
    )
    return {"fields": q("select count(*) from sampled").fetchone()[0]}


if __name__ == "__main__":
    start()
    gate("assembly", build)
