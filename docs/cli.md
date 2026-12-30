# CLI reference

Generated from the `clap` definitions in `src/cli/`. Run `just cli-docs` to refresh.

| Subcommand | Summary |
| --- | --- |
| [`build`](#overture-stac-build) | Build a STAC catalog on disk from a data bucket |
| [`list-releases`](#overture-stac-list-releases) | List release IDs currently in the data bucket, newest first |
| [`reconcile`](#overture-stac-reconcile) | Compare the live STAC catalog against the data bucket and report drift. Exits non-zero when out of sync unless `--apply` writes the fixes |
| [`refresh-root`](#overture-stac-refresh-root) | Recompute derived state on the live root catalog (the `latest` flag on child links) and write it back if changed. Idempotent |
| [`validate`](#overture-stac-validate) | Validate a STAC catalog (local dir, `--url` or `--catalog-uri`) against JSON Schema, link integrity and Overture rules. Exits non-zero on any failure |

## `overture-stac build`

Build a STAC catalog on disk from a data bucket

```text
Usage: overture-stac build [OPTIONS]
```

| Option | Default | Description |
| --- | --- | --- |
| `--output <OUTPUT>` | `public_releases` | Output path for the catalog |
| `--data-uri <DATA_URI>` | `s3://overturemaps-us-west-2` | Object-store URI to the data bucket (s3://, gs://, az://, file:// ...) |
| `--extras-uri <EXTRAS_URI>` | `s3://overturemaps-extras-us-west-2` | Object-store URI to the extras bucket (holds PMTiles). Pass an empty string to skip |
| `--debug` |  | Sample mode: up to 3 items per collection and per changelog partition |
| `--concurrency <CONCURRENCY>` |  | Concurrent theme-processing futures. Defaults to `num_cpus / 2` (min 1) |
| `--release-version <RELEASE_VERSION>` |  | Release version to generate STAC for (e.g. 2026-12-16.0). When omitted, all releases are processed |
| `--schema-version <SCHEMA_VERSION>` |  | Schema version for the release (e.g. 2.0.0). When omitted, resolved from Parquet metadata or the Overture release calendar, and left null if neither matches |
| `--root-href <ROOT_HREF>` | `https://stac.overturemaps.org` | Public root URL the catalog will be hosted at, used to build absolute 'self' links. Override for staging/testing, e.g. https://staging.overturemaps.org/stac/pr/123 |
| `--validate` |  | Validate the catalog after writing. Fails the run on any failure |
| `--generate-latest-ddb` |  | Also build `latest.ddb` into the output dir and link it from the root catalog (needs the DuckDB CLI, checked before anything is built) |

## `overture-stac list-releases`

List release IDs currently in the data bucket, newest first

```text
Usage: overture-stac list-releases [OPTIONS]
```

| Option | Default | Description |
| --- | --- | --- |
| `--data-uri <DATA_URI>` | `s3://overturemaps-us-west-2` | Object-store URI to the data bucket (s3://, gs://, az://, file:// ...) |

## `overture-stac reconcile`

Compare the live STAC catalog against the data bucket and report drift. Exits non-zero when out of sync unless `--apply` writes the fixes

```text
Usage: overture-stac reconcile [OPTIONS]
```

| Option | Default | Description |
| --- | --- | --- |
| `--catalog-uri <CATALOG_URI>` | `s3://overturemaps-extras-us-west-2/stac/` | Object-store URI to the catalog storage (may include a path prefix). Same URI is used for both read and write |
| `--data-uri <DATA_URI>` | `s3://overturemaps-us-west-2` | Object-store URI to the data bucket (s3://, gs://, az://, file:// ...) |
| `--extras-uri <EXTRAS_URI>` | `s3://overturemaps-extras-us-west-2` | Object-store URI to the extras bucket (holds PMTiles). Only used when --apply builds a new release. Pass an empty string to skip PMTiles discovery |
| `--root-href <ROOT_HREF>` | `https://stac.overturemaps.org` | Public root URL baked into `self:` links when apply builds new releases |
| `--apply` |  | Actually apply the diff (write to --catalog-uri). Without this flag the command is read-only and only reports drift |
| `--backup-catalog` |  | Before --apply mutates anything, copy the existing catalog.json to catalog.json.bak-YYYYMMDD-HHMMSS in the same location |
| `--validate` |  | Validate each newly-built release locally before uploading AND run a bucket-mode validation of the whole catalog after apply completes (covers the mutated root). Fails the run on any failure |
| `--concurrency <CONCURRENCY>` |  | Concurrent theme-processing futures used when building added releases |
| `--generate-latest-ddb` |  | With --apply, build and publish `latest.ddb` (needs the DuckDB CLI, checked before anything is written). Without it, the `latest.ddb` root link is removed when `latest` changes, so it never points at an older release |

## `overture-stac refresh-root`

Recompute derived state on the live root catalog (the `latest` flag on child links) and write it back if changed. Idempotent

```text
Usage: overture-stac refresh-root [OPTIONS]
```

| Option | Default | Description |
| --- | --- | --- |
| `--catalog-uri <CATALOG_URI>` | `s3://overturemaps-extras-us-west-2/stac/` | Object-store URI to the catalog bucket. Must point at the catalog root |
| `--data-uri <DATA_URI>` | `s3://overturemaps-us-west-2` | Object-store URI to the data bucket that `latest.ddb` views read from |
| `--generate-latest-ddb` |  | Build and publish `latest.ddb` (needs the DuckDB CLI). Without it, the `latest.ddb` root link is removed when `latest` changes, so it never points at an older release |

## `overture-stac validate`

Validate a STAC catalog (local dir, `--url` or `--catalog-uri`) against JSON Schema, link integrity and Overture rules. Exits non-zero on any failure

```text
Usage: overture-stac validate [OPTIONS] <DIR|--url <URL>|--catalog-uri <CATALOG_URI>>
```

| Option | Default | Description |
| --- | --- | --- |
| `<DIR>` |  | Local directory containing the built catalog (must have catalog.json at the root). Mutually exclusive with --url and --catalog-uri |
| `--url <URL>` |  | Remote catalog root URL to fetch and crawl over HTTP (e.g. https://stac.overturemaps.org/catalog.json). Tests what the CDN serves to users. Intended for a scheduled prod health check that runs independently of publish |
| `--catalog-uri <CATALOG_URI>` |  | Object-store URI of the catalog storage (e.g. s3://overturemaps-extras-us-west-2/stac/). Tests the source of truth in the bucket, independent of CDN cache state. Anonymous S3 access is used when no AWS credentials are set in the environment |
| `--concurrency <CONCURRENCY>` |  | Concurrent HTTP GETs / object-store GETs (remote/bucket, capped at 16) or file-check futures (local mode). Defaults to num_cpus / 2 (min 1) |
| `--json` |  | Emit machine-readable JSON summary instead of pretty text |
| `--no-overture-rules` |  | Skip Overture-specific rules (required `aws`/`azure` assets, license enum, PMTiles media type, WGS84 bbox sanity). Useful when validating an offline fixture that doesn't have prod-shaped assets. Schema + link checks still run |
