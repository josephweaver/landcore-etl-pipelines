"""Check valid SCYM pixel support for Run03 outcomes by dominant CDL crop."""

import sys

import duckdb

c = duckdb.connect(config={"threads": 2, "memory_limit": "4GB"})
c.read_parquet(sys.argv[1]).create_view("src")
c.read_parquet(sys.argv[2]).create_view("panel")
c.execute("""create table support as select id,yr,crop,crop_share,s.n as n,s.na_n,s.pct_na_all,
    (s.n-s.na_n)/nullif(s.n,0) valid_fraction, p.corn_yield_mean=s.corn_yield_mean as same_yield
    from panel p join 'linked.parquet' using(id,yr)
    join src s on p.id=concat(s.tile_coord,'_',s.field_ID) and p.yr=s.year""")
print(c.sql("from support limit 4").df().to_string(index=False))
n, distinct, ok = c.sql(
    "select count(*),count(distinct(id,yr)),bool_and(same_yield) from support"
).fetchone()
if n != distinct or n != c.sql("select count(*) from panel").fetchone()[0] or not ok:
    raise ValueError("Yield keys or values differ")
c.execute("copy support to 'support.parquet' (format parquet)")
print(
    c.sql("""select crop,crop_share>=0.8 as strong,count(*) as rows_n,median(n) as med_n,median(na_n) as med_na,
median(pct_na_all) as med_missing,median(valid_fraction) as med_valid,median(n-na_n) as med_count,
countif(n-na_n<=5) as few from support group by all order by 1,2""")
    .df()
    .to_string(index=False)
)
