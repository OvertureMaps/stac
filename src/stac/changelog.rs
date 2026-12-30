//! The GERS changelog of a release — one Collection with one Item per parquet file.
//!
//! Data bucket layout:
//! `changelog/{release}/theme=*/type=*/change_type=*/*.parquet`.
//! The files hold a `bbox` column but no `geo` metadata, so each Item footprint comes
//! from the parquet row-group statistics.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use futures::stream::{StreamExt, TryStreamExt};
use serde_json::{json, Map as JsonMap};
use stac::{Bbox, Collection, Extent, Item, SpatialExtent, TemporalExtent};

use crate::stac::theme::{add_storage_assets, fragment_item};
use crate::storage::{list_top_level, list_top_level_files, read_bbox_stats, Bucket, TopLevelFile};
use crate::Result;

/// Collection id, and the directory it is written to under the release.
pub const CHANGELOG_ID: &str = "changelog";

const CONCURRENCY: usize = 64;

pub struct Changelog {
    pub collection: Collection,
    pub items: Vec<Item>,
}

struct ChangelogFile {
    theme: String,
    feature_type: String,
    change_type: String,
    file: TopLevelFile,
}

/// Returns `None` when the release has no changelog.
pub async fn build_changelog(
    bucket: &Bucket,
    release: &str,
    schema_version: &str,
    debug: bool,
    release_datetime: DateTime<Utc>,
) -> Result<Option<Changelog>> {
    let files = list_changelog_files(bucket, release, debug).await?;
    let items: Vec<Option<Item>> = futures::stream::iter(files)
        .map(|file| changelog_item(bucket, file, release_datetime))
        .buffered(CONCURRENCY)
        .try_collect()
        .await?;
    let items: Vec<Item> = items.into_iter().flatten().collect();

    let mut bboxes = items.iter().filter_map(|item| item.bbox);
    let Some(mut extent_bbox) = bboxes.next() else {
        tracing::warn!(release, "no changelog files found, skipping the changelog");
        return Ok(None);
    };
    bboxes.for_each(|bbox: Bbox| extent_bbox.update(bbox));

    let mut collection = Collection::new(
        CHANGELOG_ID,
        format!(
            "GERS changelog for the Overture {release} release: the features added, removed, \
             changed and unchanged since the previous release, one parquet file per Item."
        ),
    );
    collection.title = Some("GERS changelog".into());
    // The changelog spans every theme, so it has no single data license.
    collection.license = "other".into();
    collection.extent = Extent {
        spatial: SpatialExtent {
            bbox: vec![extent_bbox],
        },
        temporal: TemporalExtent {
            interval: vec![[Some(release_datetime), Some(release_datetime)]],
        },
        additional_fields: JsonMap::new(),
    };
    collection.summaries = Some(
        ["theme", "feature_type", "change_type"]
            .into_iter()
            .map(|key| {
                let values: BTreeSet<&str> = items
                    .iter()
                    .filter_map(|item| item.properties.additional_fields.get(key)?.as_str())
                    .collect();
                (key.to_string(), json!(values))
            })
            .collect(),
    );
    if !schema_version.is_empty() {
        collection
            .additional_fields
            .insert("schema:version".into(), json!(schema_version));
    }

    Ok(Some(Changelog { collection, items }))
}

async fn list_changelog_files(
    bucket: &Bucket,
    release: &str,
    debug: bool,
) -> Result<Vec<ChangelogFile>> {
    let root = format!("{CHANGELOG_ID}/{release}");
    let mut out = Vec::new();
    for (theme_dir, theme) in partitions(bucket, &root, "theme=").await? {
        for (type_dir, feature_type) in partitions(bucket, &theme_dir, "type=").await? {
            for (change_dir, change_type) in partitions(bucket, &type_dir, "change_type=").await? {
                let mut files = list_top_level_files(bucket, &change_dir).await?;
                files.retain(|f| f.name.ends_with(".parquet"));
                files.sort_by(|a, b| a.name.cmp(&b.name));
                if debug {
                    files.truncate(3);
                }
                out.extend(files.into_iter().map(|f| ChangelogFile {
                    theme: theme.clone(),
                    feature_type: feature_type.clone(),
                    change_type: change_type.clone(),
                    file: TopLevelFile {
                        name: format!("{change_dir}/{}", f.name),
                        size: f.size,
                    },
                }));
            }
        }
    }
    Ok(out)
}

/// Sorted `(path, value)` of the `<key><value>` folders directly under `prefix`.
async fn partitions(bucket: &Bucket, prefix: &str, key: &str) -> Result<Vec<(String, String)>> {
    let mut names = list_top_level(bucket, prefix).await?;
    names.sort();
    Ok(names
        .into_iter()
        .filter_map(|name| {
            let value = name.strip_prefix(key)?.to_string();
            Some((format!("{prefix}/{name}"), value))
        })
        .collect())
}

async fn changelog_item(
    bucket: &Bucket,
    entry: ChangelogFile,
    release_datetime: DateTime<Utc>,
) -> Result<Option<Item>> {
    let path = &entry.file.name;
    let Some(fragment) = read_bbox_stats(bucket, path).await? else {
        tracing::warn!(path, "changelog file has no bbox, leaving it out");
        return Ok(None);
    };
    let filename = path.rsplit('/').next().unwrap_or(path);
    let part = filename.split('-').nth(1).unwrap_or(filename);
    let id = format!(
        "{}-{}-{}-{part}",
        entry.theme, entry.feature_type, entry.change_type
    );

    let mut item = fragment_item(&id, &fragment, release_datetime)?;
    item.collection = Some(CHANGELOG_ID.into());
    let props = &mut item.properties.additional_fields;
    props.insert("theme".into(), json!(entry.theme));
    // Not `type`: that is a reserved column in stac-geoparquet.
    props.insert("feature_type".into(), json!(entry.feature_type));
    props.insert("change_type".into(), json!(entry.change_type));
    add_storage_assets(&mut item, bucket, path, entry.file.size, "Parquet");
    Ok(Some(item))
}
