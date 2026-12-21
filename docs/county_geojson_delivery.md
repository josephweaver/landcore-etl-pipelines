# County GeoJSON delivery

Pipeline: `pipelines/yanroy/county_geojson.yml`.

The prerequisite is the sibling shared repository's TIGER 2025 county download
pipeline. Keep `shared-etl-pipelines` and `landcore-etl-pipelines` beside each
other when running this pipeline from a workspace.

The output is `data/tiger/county/serve/counties_2025.geojson` under the ETL
environment base directory. Upload destination:
`gdrive:Data/ETL/serve/tiger-counties-geojson/counties_2025.geojson`.
Only this file is uploaded, leaving the existing field tiles in place.

The county file has national coverage, full resolution boundaries, EPSG:4326
coordinates, and properties `GEOID`, `STATEFP`, `COUNTYFP`, `NAME`, `NAMELSAD`.
Join county `GEOID` to field `FIPS` as strings with leading zeros preserved.
Use a separate Tippecanoe county layer beside the field layer.

## Execution on November 10, 2026

The Windows ETL virtual environment referenced a missing Anaconda installation.
Used WSL Ubuntu-24.04 with an isolated uv environment at
`~/.venvs/county-geojson` and its existing configured rclone `gdrive` remote.
The one-off runner downloaded/extracted the canonical TIGER archive and called
the existing ETL `geo/geo_vector_reproject` plugin with the pipeline arguments.
Run scripts and summaries are in the sibling `.out/county-geojson-run/` directory.

Validated 3,235 source and output features, unique five-digit GEOIDs, consistent
state/county FIPS components, EPSG:4326, nonempty geometries, and zero invalid
geometries. The GeoJSON is 223,639,884 bytes.

Uploaded successfully to the sibling `tiger-counties-geojson` Drive folder.
Remote size and MD5 matched the local file:
`064dad7d1ee7f14b1b70ac27250c2b6a`.

Historical April 2 ETL error reports show Yanroy GeoJSON submissions with
`--env hpcc_msu --project-id land_core --ignore-dependencies`; those reports
record attempts, not proof that those particular submissions succeeded.
On November 10, Drive listing confirmed 88 existing Yanroy tile GeoJSON files.
