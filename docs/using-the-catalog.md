# Using the catalog

How to query the published catalog at [stac.overturemaps.org](https://stac.overturemaps.org) without walking every STAC JSON file.

## Item index

Each non-empty release catalog advertises its `collections.parquet` file through a `rel: "index"` link:

```json
{
  "rel": "index",
  "href": "https://stac.overturemaps.org/2026-12-16.0/collections.parquet",
  "type": "application/vnd.apache.parquet",
  "title": "STAC Item index (GeoParquet)"
}
```

The index contains one row per STAC Item, not per Overture feature. Each row carries the same `links` as its Item JSON. Clients can discover it by its relation and media type, then query fragment bounds and asset URLs without fetching every Item JSON. Existing child and Item links remain unchanged. Empty releases do not advertise an index. Debug builds index only their sampled Items.

For example, find candidate building files around San Francisco with DuckDB. Replace the URL with the index `href` from the chosen release:

```sql
SELECT assets.aws.href AS data_href
FROM read_parquet(
  'https://stac.overturemaps.org/2026-12-16.0/collections.parquet'
)
WHERE collection = 'building'
  AND bbox.xmin <= -122.35 AND bbox.xmax >= -122.55
  AND bbox.ymin <= 37.85 AND bbox.ymax >= 37.70;
```

Read the returned data files and apply feature-level filters to obtain the actual buildings. The index only identifies files whose bounds overlap the requested area.

## GERS changelog

When the data bucket has a changelog for a release, the release catalog links a `changelog` child Collection with one Item per Parquet file, carrying `theme`, `feature_type`, `change_type` and the file's bounds. The Collection's `summaries` list the `theme`, `feature_type` and `change_type` values present in that release, and its `geoparquet-items` asset (role `collection-mirror`) is a stac-geoparquet index of those Items, so a query for one area only needs to open the files that overlap it:

```sql
SELECT assets.aws.href AS data_href
FROM read_parquet(
  'https://stac.overturemaps.org/2026-12-16.0/changelog/items.parquet'
)
WHERE theme = 'buildings' AND feature_type = 'building'
  AND bbox.xmin <= -122.35 AND bbox.xmax >= -122.55
  AND bbox.ymin <= 37.85 AND bbox.ymax >= 37.70;
```

The changelog Collection carries `schema:version` without a `describedby` link to the feature schema, because that schema describes features rather than changelog rows. The changelog is not listed in the release `collections.parquet` or `manifest.geojson`. Debug builds take three files per change type.

## Query the latest release with DuckDB

The root `catalog.json` links to `latest.ddb`, a DuckDB database with one view per feature type over the latest release, and embeds the SQL that built it in its `duckdb` field. Either attach the prebuilt file or recreate the views locally:

```bash
curl -sf https://stac.overturemaps.org/catalog.json | jq -er .duckdb | duckdb overture.db
duckdb overture.db -c "LOAD spatial; SELECT count(*) FROM place"
```

`just duckdb` runs the first command for you.
