# Overture STAC

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Publish Release](https://github.com/OvertureMaps/stac/actions/workflows/publish-release.yaml/badge.svg)](https://github.com/OvertureMaps/stac/actions/workflows/publish-release.yaml)
[![crates.io](https://img.shields.io/crates/v/overture-stac.svg)](https://crates.io/crates/overture-stac)
[![docs.rs](https://img.shields.io/docsrs/overture-stac)](https://docs.rs/overture-stac)

`overture-stac` builds, validates and reconciles the [STAC](https://stacspec.org) catalog for public [Overture Maps](https://overturemaps.org) releases, published at [stac.overturemaps.org](https://stac.overturemaps.org/catalog.json).

It is one Rust crate with two parts:

- **CLI** (`overture-stac`): what the production workflows run. Start here.
- **Library** (`overture_stac`): for any custom Rust code that builds, updates or validates Overture STAC catalogs.

**[Browse the catalog](https://radiantearth.github.io/stac-browser/#/external/stac.overturemaps.org/catalog.json?.language=en)**

## Using the catalog

To query the published catalog rather than build it, see [`docs/using-the-catalog.md`](https://github.com/OvertureMaps/stac/blob/main/docs/using-the-catalog.md). It covers the per-release item index (`collections.parquet`), the GERS changelog (`changelog/items.parquet`) and the `latest.ddb` DuckDB database.

## Install

Requires Rust 1.90 or newer.

```bash
cargo install overture-stac
```

Or build from source:

```bash
cargo build --release
```

> **Note:** The old Python package ([1.4.0](https://pypi.org/project/overture-stac/1.4.0/) on PyPI) is retired. Its `gen-stac` command maps to `overture-stac build`.

## CLI

| Command | What it does |
| --- | --- |
| `list-releases` | List release IDs in the data bucket, newest first. |
| `build` | Write a STAC catalog to disk for all releases, or one with `--release-version`. |
| `validate` | Check a local directory, `--url` or `--catalog-uri` against schema, link and Overture rules. |
| `reconcile` | Diff a live catalog against the data bucket (releases and schema metadata). Pass `--apply` to write fixes. |
| `refresh-root` | Recompute `latest` on a live root `catalog.json` and update `latest.ddb` when `--generate-latest-ddb` is set. |

Common local commands:

```bash
# List available releases
overture-stac list-releases

# Build one release (add --debug for a fast sample of up to 3 files per type)
overture-stac build --release-version 2026-12-16.0 --output ./public_releases

# Validate the built release or the live catalog
overture-stac validate ./public_releases/2026-12-16.0
overture-stac validate --url https://stac.overturemaps.org/catalog.json
```

The CLI reads Overture's public S3 bucket by default without AWS credentials. Pass `--data-uri` to read another bucket over `s3://`, `gs://`, `az://`, `file://` or `http(s)://`.

See [`docs/cli.md`](https://github.com/OvertureMaps/stac/blob/main/docs/cli.md) for every subcommand flag and default, and [`docs/architecture.md`](https://github.com/OvertureMaps/stac/blob/main/docs/architecture.md) for how production publishing runs `reconcile` and `refresh-root`.

## Library

The same crate exposes the building blocks as `overture_stac`:

- `overture_stac::stac`: build release catalogs and changelogs, write them to disk, update the root catalog and validate the result.
- `overture_stac::storage`: read buckets (`Bucket`), Parquet footers and the release calendar.

Build and save one release:

```rust,no_run
use std::path::Path;

use overture_stac::{stac, storage};

#[tokio::main]
async fn main() -> overture_stac::Result<()> {
    let bucket = storage::Bucket::from_url("s3://overturemaps-us-west-2")?;
    let release = stac::list_release_ids(&bucket, "release").await?.remove(0);
    let schema = match storage::resolve_schema_version_from_parquet(&bucket, &release).await? {
        Some(v) => v,
        None => storage::resolve_schema_version_from_calendar(&release)
            .await?
            .unwrap_or_default(),
    };

    let output = Path::new("public_releases");
    let catalog = stac::build_single_release(
        &bucket,
        None,  // extras bucket with PMTiles
        &release,
        &schema,
        &format!("{release} Overture Release"),
        true,  // debug: sample a few fragments per type
        8,     // concurrency
        output,
    )
    .await?;

    stac::save_sub_catalog(&catalog, "https://example.com", &output.join(&release))
}
```

`build_single_release` reads the bucket and writes `manifest.geojson`. `save_sub_catalog` writes the STAC JSON files, `collections.parquet` and any `changelog` files.

The CLI ties the remaining steps together, such as writing the root `catalog.json` across releases. With the library you wire them yourself. The API follows what the CLI needs and can change between versions, so pin the version you depend on. See [docs.rs](https://docs.rs/overture-stac) for the full reference.

## Development

A [`justfile`](https://github.com/OvertureMaps/stac/blob/main/justfile) collects the common commands. Install [just](https://github.com/casey/just) with `brew install just` and run `just` to list recipes. `just check` runs `cargo fmt --check` and `cargo test`, and `just lint` runs `cargo clippy`.
