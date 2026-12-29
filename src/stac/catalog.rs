//! Assembly of the release catalog + the equivalent of pystac's
//! `normalize_hrefs` + `save(catalog_type=ABSOLUTE_PUBLISHED)`.
//!
//! We build typed `stac::Catalog`, `stac::Collection`, `stac::Item` values via `theme.rs`,
//! then walk the tree at save time — attaching root/parent/self/child/item links with
//! absolute hrefs — and serialize each node via `stac_io::write` (which uses the `stac`
//! crate's Serialize impls). `collections.parquet` is written via
//! `stac::geoparquet` through the `ItemCollection::into_geoparquet_path` helper.

use chrono::{Datelike, NaiveDate, TimeZone, Utc};
use regex::Regex;
use serde_json::{json, Value};
use stac::geoparquet::WriterOptions;
use stac::{Catalog, Collection, Item, ItemCollection, Link};
use stac_io::IntoGeoparquetPath;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, OnceLock};

use crate::stac::changelog::{build_changelog, Changelog, CHANGELOG_ID};
use crate::stac::root::{
    ROOT_CATALOG_ICON_CDN_HREF, ROOT_CATALOG_ICON_HREF, ROOT_CATALOG_ICON_MEDIA_TYPE,
    ROOT_CATALOG_TITLE,
};
use crate::stac::theme::{process_theme, ThemeResult};
use crate::stac::{pmtiles, registry};
use crate::storage::{list_top_level, Bucket};
use crate::{Error, Result, ResultExt};

/// stac-geoparquet index of the changelog Items. Not `{release}/changelog.parquet`:
/// old overturemaps-py probes that path and would read it as feature changes.
const CHANGELOG_INDEX: &str = "items.parquet";

pub async fn list_release_ids(bucket: &Bucket, prefix: &str) -> Result<Vec<String>> {
    let mut ids = list_top_level(bucket, prefix).await?;
    ids.retain(|id| release_id_re().is_match(id));
    ids.sort_by(|a, b| b.cmp(a));
    Ok(ids)
}

/// Reject anything that isn't a canonical Overture release ID (`YYYY-MM-DD.N`).
/// Guards the public API — any caller that reaches [`build_single_release`]
/// gets the same path-traversal check the CLI applies up front, so
/// `output.join(release)` can never escape `output`.
pub fn validate_release_id(release: &str) -> Result<()> {
    if release_id_re().is_match(release) {
        Ok(())
    } else {
        Err(Error::InvalidReleaseVersion(release.to_string()))
    }
}

fn release_id_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\d{4}-\d{2}-\d{2}\.\d+$").unwrap())
}

/// Handle to a fully-assembled release, ready to save. Carries typed stac values plus
/// the extras that only get materialized during `save_absolute_published`.
pub struct ReleaseCatalog {
    pub catalog: Catalog,
    pub bundles: Vec<ThemeResult>,
    /// Extra top-level links to attach after root (e.g. neighbor prev/next).
    pub neighbor_links: Vec<Link>,
    /// Optional list of child catalogs when this catalog is the multi-release root.
    pub sub_children: Vec<ReleaseCatalog>,
    /// Extra fields to render on this catalog's own `rel: child` link when it's nested
    /// under a parent (e.g. `latest: true` on the newest release).
    pub extra_child_fields: serde_json::Map<String, Value>,
    /// The release's GERS changelog, saved as a child Collection next to the themes.
    pub changelog: Option<Changelog>,
}

/// Assemble one release, writing its `manifest.geojson` under `output/<release>`.
/// `collections.parquet` needs the item links, so it is only written once the result is
/// saved with [`save_sub_catalog`] or [`save_root_catalog`].
#[allow(clippy::too_many_arguments)]
pub async fn build_single_release(
    bucket: &Bucket,
    extras_bucket: Option<&Bucket>,
    release: &str,
    schema: &str,
    title: &str,
    debug: bool,
    concurrency: usize,
    output: &Path,
) -> Result<ReleaseCatalog> {
    validate_release_id(release)?;
    let out_dir = output.join(release);
    std::fs::create_dir_all(&out_dir).with_context(|| format!("mkdir {}", out_dir.display()))?;

    let date_part = release
        .split('.')
        .next()
        .ok_or_else(|| Error::ParseReleaseDate(release.to_string()))?;
    let release_date = NaiveDate::parse_from_str(date_part, "%Y-%m-%d")
        .map_err(|_| Error::ParseReleaseDate(release.to_string()))?;
    let release_dt = Utc
        .with_ymd_and_hms(
            release_date.year(),
            release_date.month(),
            release_date.day(),
            0,
            0,
            0,
        )
        .single()
        .ok_or_else(|| Error::ParseReleaseDate(release.to_string()))?;

    let available_pmtiles = match extras_bucket {
        Some(eb) => pmtiles::discover(eb, release).await,
        None => BTreeMap::new(),
    };

    let release_prefix = format!("release/{release}");
    let mut theme_keys = list_top_level(bucket, &release_prefix).await?;
    theme_keys.sort();
    let theme_paths: Vec<String> = theme_keys
        .into_iter()
        .map(|k| format!("{release_prefix}/{k}"))
        .collect();

    let bucket_arc = Arc::new(bucket.clone_ref());
    let pmtiles_arc = Arc::new(available_pmtiles);
    let mut results = process_themes_parallel(
        theme_paths,
        bucket_arc,
        release.to_string(),
        schema.to_string(),
        debug,
        release_dt,
        pmtiles_arc,
        concurrency,
    )
    .await?;
    results.sort_by(|a, b| a.theme_name.cmp(&b.theme_name));

    let mut manifest_items = Vec::new();
    for r in &results {
        manifest_items.extend(r.manifest_items.iter().cloned());
    }
    let manifest = json!({"type": "FeatureCollection", "features": manifest_items});
    std::fs::write(
        out_dir.join("manifest.geojson"),
        serde_json::to_vec(&manifest)?,
    )?;

    // Kept out of collections.parquet and the manifest: clients read those as data.
    let changelog = build_changelog(bucket, release, schema, debug, release_dt).await?;

    // Release catalog metadata.
    let mut catalog = Catalog::new(
        release,
        format!("Geoparquet data released in the Overture {release} release"),
    );
    catalog.title = Some(title.to_string());
    // No stac_extensions here: storage/alternate-assets fields are only used at
    // the item level, and declaring them on this Catalog without also carrying
    // e.g. `storage:schemes` puts the doc outside the extension's Catalog oneOf
    // branch. Extensions belong where their fields actually appear.
    catalog
        .additional_fields
        .insert("release:version".into(), json!(release));
    if !schema.is_empty() {
        catalog
            .additional_fields
            .insert("schema:version".into(), json!(schema));
        catalog
            .additional_fields
            .insert("schema:tag".into(), json!(schema_tag_url(schema)));
    }

    Ok(ReleaseCatalog {
        catalog,
        bundles: results,
        neighbor_links: Vec::new(),
        sub_children: Vec::new(),
        extra_child_fields: serde_json::Map::new(),
        changelog,
    })
}

#[allow(clippy::too_many_arguments)]
async fn process_themes_parallel(
    theme_paths: Vec<String>,
    bucket: Arc<Bucket>,
    release: String,
    schema: String,
    debug: bool,
    release_dt: chrono::DateTime<Utc>,
    pmtiles: Arc<BTreeMap<String, String>>,
    concurrency: usize,
) -> Result<Vec<ThemeResult>> {
    use futures::stream::{FuturesUnordered, StreamExt};
    let mut in_flight = FuturesUnordered::new();
    let mut paths_iter = theme_paths.into_iter();
    let mut results = Vec::new();
    for _ in 0..concurrency.max(1) {
        if let Some(p) = paths_iter.next() {
            in_flight.push(spawn_theme(
                bucket.clone(),
                p,
                release.clone(),
                schema.to_string(),
                debug,
                release_dt,
                pmtiles.clone(),
            ));
        }
    }
    while let Some(r) = in_flight.next().await {
        results.push(r?);
        if let Some(p) = paths_iter.next() {
            in_flight.push(spawn_theme(
                bucket.clone(),
                p,
                release.clone(),
                schema.to_string(),
                debug,
                release_dt,
                pmtiles.clone(),
            ));
        }
    }
    Ok(results)
}

async fn spawn_theme(
    bucket: Arc<Bucket>,
    theme_path: String,
    release: String,
    schema: String,
    debug: bool,
    release_dt: chrono::DateTime<Utc>,
    pmtiles: Arc<BTreeMap<String, String>>,
) -> Result<ThemeResult> {
    process_theme(
        &bucket,
        &theme_path,
        &release,
        &schema,
        debug,
        release_dt,
        &pmtiles,
    )
    .await
}

/// Whether a schema version is a plain `X.Y.Z` release version.
pub fn is_schema_version(schema: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\d+\.\d+\.\d+$").unwrap())
        .is_match(schema)
}

/// GitHub release URL written to `schema:tag` for a bare `X.Y.Z` schema version.
pub fn schema_tag_url(schema: &str) -> String {
    let major = schema
        .split_once('.')
        .and_then(|(major, _)| major.parse::<u64>().ok())
        .unwrap_or_default();
    if major >= 2 {
        format!("https://github.com/OvertureMaps/schema/releases/tag/overture-schema-v{schema}")
    } else {
        format!("https://github.com/OvertureMaps/schema/releases/tag/v{schema}")
    }
}

/// Download URL for the GeoJSON-form schema definition, when a release asset exists.
pub fn schema_definition_url(schema: &str) -> Option<String> {
    let major = schema
        .split_once('.')
        .and_then(|(major, _)| major.parse::<u64>().ok())?;
    (major >= 2).then(|| format!(
        "https://github.com/OvertureMaps/schema/releases/download/overture-schema-v{schema}/overture-schema.json"
    ))
}

fn schema_definition_link(schema: &str) -> Option<Link> {
    let mut link = Link::new(schema_definition_url(schema)?, "describedby");
    link.r#type = Some("application/schema+json".into());
    link.title = Some("GeoJSON schema definition".into());
    Some(link)
}

/// `all_ids` must be newest-first (per `list_release_ids`).
pub fn compute_neighbor_links(id: &str, all_ids: &[String], root_href: &str) -> Vec<Link> {
    let Some(idx) = all_ids.iter().position(|x| x == id) else {
        return Vec::new();
    };
    let root = root_href.trim_end_matches('/');
    let mut out = Vec::new();
    if idx > 0 {
        let newer = &all_ids[idx - 1];
        let mut l = Link::new(format!("{root}/{newer}/catalog.json"), "next");
        l.r#type = Some("application/json".into());
        l.title = Some(format!("{newer} Overture Release"));
        out.push(l);
    }
    if idx < all_ids.len() - 1 {
        let older = &all_ids[idx + 1];
        let mut l = Link::new(format!("{root}/{older}/catalog.json"), "prev");
        l.r#type = Some("application/json".into());
        l.title = Some(format!("{older} Overture Release"));
        out.push(l);
    }
    out
}

pub fn link_neighbor_releases(catalog: &mut ReleaseCatalog, all_ids: &[String], root_href: &str) {
    catalog.neighbor_links = compute_neighbor_links(&catalog.catalog.id, all_ids, root_href);
}

/// Save the root catalog and its sub-catalogs under `dest`.
pub fn save_root_catalog(root: &ReleaseCatalog, root_href: &str, dest: &Path) -> Result<()> {
    let root_href = root_href.trim_end_matches('/');
    std::fs::create_dir_all(dest)?;
    let self_href = format!("{root_href}/catalog.json");
    write_release(root, &self_href, &self_href, ROOT_CATALOG_TITLE, dest, None)
}

/// Save a sub-catalog (a single release) under `dest`, wired to the root at `{root_href}/catalog.json`.
pub fn save_sub_catalog(sub: &ReleaseCatalog, root_href: &str, dest: &Path) -> Result<()> {
    let root_href = root_href.trim_end_matches('/');
    let release_id = &sub.catalog.id;
    std::fs::create_dir_all(dest)?;
    let self_href = format!("{root_href}/{release_id}/catalog.json");
    let root_catalog_href = format!("{root_href}/catalog.json");
    let parent = Some((root_catalog_href.clone(), ROOT_CATALOG_TITLE.to_string()));
    write_release(
        sub,
        &self_href,
        &root_catalog_href,
        ROOT_CATALOG_TITLE,
        dest,
        parent,
    )
}

fn write_release(
    release: &ReleaseCatalog,
    self_href: &str,
    root_href: &str,
    root_title: &str,
    dest: &Path,
    parent: Option<(String, String)>,
) -> Result<()> {
    let mut catalog = release.catalog.clone();
    catalog.links.clear();

    // root
    catalog.links.push(mk_link(
        "root",
        root_href,
        Some("application/json"),
        Some(root_title),
    ));
    if let Some(link) = catalog
        .additional_fields
        .get("schema:version")
        .and_then(Value::as_str)
        .and_then(schema_definition_link)
    {
        catalog.links.push(link);
    }
    if parent.is_none() {
        catalog.links.push(mk_link(
            "icon",
            ROOT_CATALOG_ICON_HREF,
            Some(ROOT_CATALOG_ICON_MEDIA_TYPE),
            None,
        ));
        catalog.links.push(mk_link(
            "alternate",
            ROOT_CATALOG_ICON_CDN_HREF,
            Some(ROOT_CATALOG_ICON_MEDIA_TYPE),
            Some("jsDelivr mirror of the catalog icon"),
        ));
    }

    if release.bundles.iter().any(|theme| {
        theme
            .type_collections
            .iter()
            .any(|(_, _, items, _)| !items.is_empty())
    }) {
        catalog.links.push(mk_link(
            "index",
            &format!("{}/collections.parquet", strip_last(self_href)),
            Some("application/vnd.apache.parquet"),
            Some("STAC Item index (GeoParquet)"),
        ));
    }

    // children (themes for a release catalog; nested release catalogs for the top-level catalog)
    for r in &release.bundles {
        let href = format!("{}/{}/catalog.json", strip_last(self_href), r.theme_name);
        let title = r
            .theme_catalog
            .title
            .clone()
            .unwrap_or_else(|| r.theme_name.clone());
        catalog.links.push(mk_link(
            "child",
            &href,
            Some("application/json"),
            Some(&title),
        ));
    }
    if release.changelog.is_some() {
        catalog.links.push(mk_link(
            "child",
            &format!("{}/{CHANGELOG_ID}/collection.json", strip_last(self_href)),
            Some("application/json"),
            Some("GERS changelog"),
        ));
    }
    for c in &release.sub_children {
        let href = format!("{}/{}/catalog.json", strip_last(self_href), c.catalog.id);
        let title = c
            .catalog
            .title
            .clone()
            .unwrap_or_else(|| c.catalog.id.clone());
        let mut link = mk_link("child", &href, Some("application/json"), Some(&title));
        for (k, v) in &c.extra_child_fields {
            link.additional_fields.insert(k.clone(), v.clone());
        }
        catalog.links.push(link);
    }

    // neighbor prev/next
    for l in &release.neighbor_links {
        catalog.links.push(l.clone());
    }

    // parent
    if let Some((h, t)) = &parent {
        catalog
            .links
            .push(mk_link("parent", h, Some("application/json"), Some(t)));
    }
    // self
    catalog
        .links
        .push(mk_link("self", self_href, Some("application/json"), None));

    stac_io::write(dest.join("catalog.json"), catalog.clone())
        .with_context(|| format!("write {}/catalog.json", dest.display()))?;

    // Recurse: theme children
    let self_title = release
        .catalog
        .title
        .clone()
        .unwrap_or_else(|| release.catalog.id.clone());
    let mut items = Vec::new();
    for r in &release.bundles {
        let child_dir = dest.join(&r.theme_name);
        std::fs::create_dir_all(&child_dir)?;
        let child_self = format!("{}/{}/catalog.json", strip_last(self_href), r.theme_name);
        items.extend(write_theme(
            r,
            &child_self,
            root_href,
            root_title,
            &child_dir,
            (self_href.to_string(), self_title.clone()),
        )?);
    }
    write_collections_parquet(&dest.join("collections.parquet"), items)?;
    if let Some(changelog) = &release.changelog {
        write_changelog(
            changelog,
            &format!("{}/{CHANGELOG_ID}/collection.json", strip_last(self_href)),
            root_href,
            root_title,
            &dest.join(CHANGELOG_ID),
            (self_href.to_string(), self_title.clone()),
        )?;
    }
    // Recurse: nested release catalogs
    for c in &release.sub_children {
        let child_dir = dest.join(&c.catalog.id);
        std::fs::create_dir_all(&child_dir)?;
        let child_self = format!("{}/{}/catalog.json", strip_last(self_href), c.catalog.id);
        write_release(
            c,
            &child_self,
            root_href,
            root_title,
            &child_dir,
            Some((self_href.to_string(), self_title.clone())),
        )?;
    }
    Ok(())
}

fn write_theme(
    result: &ThemeResult,
    self_href: &str,
    root_href: &str,
    root_title: &str,
    dest: &Path,
    parent: (String, String),
) -> Result<Vec<Item>> {
    let mut catalog = result.theme_catalog.clone();
    catalog.links.clear();
    catalog.links.push(mk_link(
        "root",
        root_href,
        Some("application/json"),
        Some(root_title),
    ));
    for l in &result.theme_extra_links {
        catalog.links.push(l.clone());
    }
    for (type_name, _, _, _) in &result.type_collections {
        let href = format!("{}/{}/collection.json", strip_last(self_href), type_name);
        catalog.links.push(mk_link(
            "child",
            &href,
            Some("application/json"),
            Some(type_name),
        ));
    }
    catalog.links.push(mk_link(
        "parent",
        &parent.0,
        Some("application/json"),
        Some(&parent.1),
    ));
    catalog
        .links
        .push(mk_link("self", self_href, Some("application/json"), None));

    stac_io::write(dest.join("catalog.json"), catalog)?;

    let theme_title = result
        .theme_catalog
        .title
        .clone()
        .unwrap_or_else(|| result.theme_name.clone());
    let mut written = Vec::new();
    for (type_name, collection, items, extra_links) in &result.type_collections {
        let coll_dir = dest.join(type_name);
        std::fs::create_dir_all(&coll_dir)?;
        let coll_href = format!("{}/{}/collection.json", strip_last(self_href), type_name);
        written.extend(write_collection(
            collection,
            items,
            extra_links,
            &coll_href,
            root_href,
            root_title,
            &coll_dir,
            (self_href.to_string(), theme_title.clone()),
        )?);
    }
    Ok(written)
}

#[allow(clippy::too_many_arguments)]
fn write_collection(
    collection: &Collection,
    items: &[Item],
    extra_links: &[Link],
    self_href: &str,
    root_href: &str,
    root_title: &str,
    dest: &Path,
    parent: (String, String),
) -> Result<Vec<Item>> {
    let mut coll = collection.clone();
    coll.links.clear();
    coll.links.push(mk_link(
        "root",
        root_href,
        Some("application/json"),
        Some(root_title),
    ));
    // The schema definition describes features, not changelog rows.
    if collection.id != CHANGELOG_ID {
        if let Some(link) = coll
            .additional_fields
            .get("schema:version")
            .and_then(Value::as_str)
            .and_then(schema_definition_link)
        {
            coll.links.push(link);
        }
    }
    for l in extra_links {
        coll.links.push(l.clone());
    }
    for it in items {
        let href = format!("{}/{}/{}.json", strip_last(self_href), it.id, it.id);
        coll.links
            .push(mk_link("item", &href, Some("application/geo+json"), None));
    }
    coll.links.push(mk_link(
        "parent",
        &parent.0,
        Some("application/json"),
        Some(&parent.1),
    ));
    coll.links
        .push(mk_link("self", self_href, Some("application/json"), None));

    stac_io::write(dest.join("collection.json"), coll)?;

    let type_name = collection.id.clone();
    let mut written = Vec::with_capacity(items.len());
    for it in items {
        let item_dir = dest.join(&it.id);
        std::fs::create_dir_all(&item_dir)?;
        let item_self = format!("{}/{}/{}.json", strip_last(self_href), it.id, it.id);
        written.push(write_item(
            it, &item_self, root_href, root_title, &item_dir, self_href, &type_name,
        )?);
    }
    Ok(written)
}

/// Write the changelog Collection, its Items and the stac-geoparquet index of them.
fn write_changelog(
    changelog: &Changelog,
    self_href: &str,
    root_href: &str,
    root_title: &str,
    dest: &Path,
    parent: (String, String),
) -> Result<()> {
    std::fs::create_dir_all(dest)?;
    let base = strip_last(self_href);

    let mut collection = changelog.collection.clone();
    let mut index = stac::Asset::new(format!("{base}/{CHANGELOG_INDEX}"));
    index.r#type = Some("application/vnd.apache.parquet".into());
    index.title = Some("STAC Item index (GeoParquet)".into());
    index.description = Some(
        "Index of the changelog Items, with one Item per parquet file. Files are split by theme, \
         feature_type, change_type and area."
            .into(),
    );
    index.roles = vec!["collection-mirror".into()];
    collection.assets.insert("geoparquet-items".into(), index);

    let license = mk_link(
        "license",
        "https://docs.overturemaps.org/attribution/",
        Some("text/html"),
        Some("Overture attribution and licensing"),
    );
    let items = write_collection(
        &collection,
        &changelog.items,
        &[license],
        self_href,
        root_href,
        root_title,
        dest,
        parent,
    )?;

    write_collections_parquet(&dest.join(CHANGELOG_INDEX), items)
}

fn write_item(
    item: &Item,
    self_href: &str,
    root_href: &str,
    root_title: &str,
    dest: &Path,
    collection_href: &str,
    collection_id: &str,
) -> Result<Item> {
    let mut it = item.clone();
    it.links.clear();
    it.links.push(mk_link(
        "root",
        root_href,
        Some("application/json"),
        Some(root_title),
    ));
    it.links.push(mk_link(
        "collection",
        collection_href,
        Some("application/json"),
        Some(collection_id),
    ));
    it.links.push(mk_link(
        "parent",
        collection_href,
        Some("application/json"),
        Some(collection_id),
    ));
    it.links
        .push(mk_link("self", self_href, Some("application/json"), None));
    it.collection = Some(collection_id.to_string());

    stac_io::write(dest.join(format!("{}.json", item.id)), it.clone())?;
    Ok(it)
}

fn mk_link(rel: &str, href: &str, media_type: Option<&str>, title: Option<&str>) -> Link {
    let mut l = Link::new(href, rel);
    l.r#type = media_type.map(str::to_string);
    l.title = title.map(str::to_string);
    l
}

fn strip_last(href: &str) -> String {
    if let Some(idx) = href.rfind('/') {
        href[..idx].to_string()
    } else {
        href.to_string()
    }
}

/// Build the top-level `Overture Releases` catalog (multi-release path).
/// `schema_versions` maps release id to schema version; missing ids are left unset.
#[allow(clippy::too_many_arguments)]
pub async fn build_top_catalog(
    bucket: &Bucket,
    extras_bucket: Option<&Bucket>,
    ids: &[String],
    schema_versions: &HashMap<String, String>,
    root_href: &str,
    debug: bool,
    concurrency: usize,
    output: &Path,
) -> Result<ReleaseCatalog> {
    let mut children: Vec<ReleaseCatalog> = Vec::new();
    for (idx, release) in ids.iter().enumerate() {
        let title = format!("{release} Overture Release");
        let schema = schema_versions.get(release).map_or("", String::as_str);
        let mut child = build_single_release(
            bucket,
            extras_bucket,
            release,
            schema,
            &title,
            debug,
            concurrency,
            output,
        )
        .await?;
        link_neighbor_releases(&mut child, ids, root_href);
        if idx == 0 {
            // Signal "this is the latest release" only on the parent's rel:child
            // link — clients scanning the root's links can filter by this. Do NOT
            // stamp `latest: true` on the child catalog's own top-level: that's
            // redundant (the client already asked for this specific release) and
            // not defined by any STAC extension we declare, so strict validators
            // reject it.
            child
                .extra_child_fields
                .insert("latest".into(), json!(true));
        }
        children.push(child);
    }

    let mut top = Catalog::new("Overture Releases", "All Overture Releases");
    top.title = Some("Overture Releases".into());
    if let Some(latest) = ids.first() {
        top.additional_fields.insert("latest".into(), json!(latest));
    }
    let manifest = registry::create_manifest(bucket)
        .await
        .context("scanning registry manifest")?;
    let registry_path = bucket
        .as_s3()
        .map(|name| format!("s3://{name}/registry"))
        .unwrap_or_else(|| format!("{}/registry", bucket.name));
    top.additional_fields.insert(
        "registry".into(),
        json!({"path": registry_path, "manifest": manifest}),
    );

    Ok(ReleaseCatalog {
        catalog: top,
        bundles: Vec::new(),
        neighbor_links: Vec::new(),
        sub_children: children,
        extra_child_fields: serde_json::Map::new(),
        changelog: None,
    })
}

fn write_collections_parquet(path: &Path, items: Vec<Item>) -> Result<()> {
    if items.is_empty() {
        // Empty releases have neither an Item index nor an index link.
        return Ok(());
    }
    let coll: ItemCollection = items.into();
    coll.into_geoparquet_path(path, WriterOptions::default())
        .with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn read_catalog_json(path: &Path) -> Value {
        read_json_file(&path.join("catalog.json"))
    }

    fn read_json_file(path: &Path) -> Value {
        let bytes = std::fs::read(path).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn find_link<'a>(cat: &'a Value, rel: &str) -> Option<&'a Value> {
        cat.get("links")
            .and_then(|v| v.as_array())
            .and_then(|links| {
                links
                    .iter()
                    .find(|l| l.get("rel").and_then(|v| v.as_str()) == Some(rel))
            })
    }

    fn minimal_release(id: &str) -> ReleaseCatalog {
        let mut catalog = Catalog::new(id, format!("Overture's {id} release"));
        catalog.title = Some(format!("{id} Overture Release"));
        ReleaseCatalog {
            catalog,
            bundles: Vec::new(),
            neighbor_links: Vec::new(),
            sub_children: Vec::new(),
            extra_child_fields: serde_json::Map::new(),
            changelog: None,
        }
    }

    #[test]
    fn sub_catalog_points_root_and_parent_at_root_catalog() {
        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("2026-09-23.0");
        let sub = minimal_release("2026-09-23.0");
        save_sub_catalog(&sub, "https://stac.example.com", &dest).unwrap();

        let doc = read_catalog_json(&dest);
        let root = find_link(&doc, "root").unwrap();
        let parent = find_link(&doc, "parent").unwrap();
        let self_link = find_link(&doc, "self").unwrap();

        assert_eq!(
            root.get("href").and_then(|v| v.as_str()),
            Some("https://stac.example.com/catalog.json"),
            "rel:root should point at the root catalog, not the sub-catalog",
        );
        assert_eq!(
            parent.get("href").and_then(|v| v.as_str()),
            Some("https://stac.example.com/catalog.json"),
            "sub-catalog should have rel:parent pointing at the root catalog",
        );
        assert_eq!(
            self_link.get("href").and_then(|v| v.as_str()),
            Some("https://stac.example.com/2026-09-23.0/catalog.json"),
        );
    }

    fn theme_with_one_item(theme_name: &str, type_name: &str, item_id: &str) -> ThemeResult {
        let mut theme_catalog = Catalog::new(theme_name, format!("{theme_name} theme"));
        theme_catalog.title = Some(theme_name.to_string());
        let mut collection = Collection::new(type_name, format!("{type_name} collection"));
        collection.title = Some(type_name.to_string());
        let mut item = Item::new(item_id);
        item.collection = Some(type_name.to_string());
        item.geometry = Some(
            serde_json::from_value(json!({
                "type": "Polygon",
                "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]],
            }))
            .unwrap(),
        );
        ThemeResult {
            theme_name: theme_name.to_string(),
            theme_catalog,
            theme_extra_links: Vec::new(),
            manifest_items: Vec::new(),
            type_collections: vec![(type_name.to_string(), collection, vec![item], Vec::new())],
        }
    }

    #[test]
    fn sub_catalog_advertises_item_index() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sub = minimal_release("2026-09-23.0");
        sub.bundles = vec![theme_with_one_item("addresses", "address", "00000")];

        for _ in 0..2 {
            save_sub_catalog(&sub, "https://stac.example.com/nested/stac/", tmp.path()).unwrap();
        }
        let doc = read_catalog_json(tmp.path());
        let indices: Vec<_> = doc["links"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|link| link["rel"] == "index")
            .collect();
        assert_eq!(
            indices,
            vec![&json!({
                "rel": "index",
                "href": "https://stac.example.com/nested/stac/2026-09-23.0/collections.parquet",
                "type": "application/vnd.apache.parquet",
                "title": "STAC Item index (GeoParquet)",
            })],
        );
        assert!(tmp.path().join("collections.parquet").is_file());
        assert!(find_link(&doc, "child").is_some());
    }

    #[test]
    fn multi_release_catalog_advertises_only_nonempty_release_indices() {
        let tmp = tempfile::tempdir().unwrap();
        let mut populated = minimal_release("2026-09-23.0");
        populated.bundles = vec![theme_with_one_item("addresses", "address", "00000")];
        let release_dir = tmp.path().join(&populated.catalog.id);

        let mut empty = minimal_release("2026-10-21.0");
        empty.bundles = vec![theme_with_one_item("addresses", "address", "00000")];
        empty.bundles[0].type_collections[0].2.clear();
        let mut root = minimal_release("Overture Releases");
        root.sub_children = vec![populated, empty];
        save_root_catalog(&root, "https://stac.example.com", tmp.path()).unwrap();

        assert!(find_link(&read_catalog_json(tmp.path()), "index").is_none());
        let populated_doc = read_catalog_json(&release_dir);
        assert_eq!(
            find_link(&populated_doc, "index").unwrap()["href"],
            "https://stac.example.com/2026-09-23.0/collections.parquet",
        );
        assert!(release_dir.join("collections.parquet").is_file());
        assert!(!tmp.path().join("2026-10-21.0/collections.parquet").exists());
        assert!(find_link(
            &read_catalog_json(&tmp.path().join("2026-10-21.0")),
            "index"
        )
        .is_none());
    }

    #[test]
    fn collections_parquet_links_match_item_json() {
        use arrow_schema::DataType;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use stac::geoparquet::FromGeoparquet;

        let tmp = tempfile::tempdir().unwrap();
        let mut sub = minimal_release("2026-09-23.0");
        sub.bundles = vec![
            theme_with_one_item("addresses", "address", "00000"),
            theme_with_one_item("buildings", "building", "00000"),
        ];
        save_sub_catalog(&sub, "https://stac.example.com", tmp.path()).unwrap();
        let path = tmp.path().join("collections.parquet");

        let index = ItemCollection::from_geoparquet_bytes(std::fs::read(&path).unwrap()).unwrap();
        let item_paths = [
            "addresses/address/00000/00000.json",
            "buildings/building/00000/00000.json",
        ];
        assert_eq!(index.items.len(), item_paths.len());
        for (row, item_path) in index.items.iter().zip(item_paths) {
            assert_eq!(
                serde_json::to_value(&row.links).unwrap(),
                read_json_file(&tmp.path().join(item_path))["links"],
                "{item_path}",
            );
        }

        let schema = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
            .unwrap()
            .schema()
            .clone();
        let DataType::List(link) = schema.field_with_name("links").unwrap().data_type() else {
            panic!("links must be a list");
        };
        let DataType::Struct(fields) = link.data_type() else {
            panic!("links must be a list of structs, got {}", link.data_type());
        };
        for name in ["href", "rel"] {
            assert!(fields.find(name).is_some(), "link struct missing {name}");
        }
    }

    #[test]
    fn sub_catalog_threads_root_href_through_theme_collection_and_item() {
        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("2026-09-23.0");
        let mut sub = minimal_release("2026-09-23.0");
        sub.bundles = vec![theme_with_one_item("addresses", "address", "00000")];
        save_sub_catalog(&sub, "https://stac.example.com", &dest).unwrap();

        let expected_root = "https://stac.example.com/catalog.json";
        let release_doc = read_catalog_json(&dest);
        let theme_doc = read_catalog_json(&dest.join("addresses"));
        let coll_doc = read_json_file(&dest.join("addresses/address/collection.json"));
        let item_doc = read_json_file(&dest.join("addresses/address/00000/00000.json"));

        for (label, doc) in [
            ("release", &release_doc),
            ("theme", &theme_doc),
            ("collection", &coll_doc),
            ("item", &item_doc),
        ] {
            let root = find_link(doc, "root").unwrap_or_else(|| panic!("{label} missing rel:root"));
            assert_eq!(
                root.get("href").and_then(|v| v.as_str()),
                Some(expected_root),
                "{label} rel:root should point at the root catalog",
            );
        }
    }

    #[test]
    fn root_catalog_has_root_self_reference_and_no_parent() {
        let tmp = tempfile::tempdir().unwrap();
        let mut root_cat = minimal_release("Overture Releases");
        root_cat.catalog.title = Some(ROOT_CATALOG_TITLE.to_string());
        save_root_catalog(&root_cat, "https://stac.example.com", tmp.path()).unwrap();

        let doc = read_catalog_json(tmp.path());
        let root = find_link(&doc, "root").unwrap();
        let icon = find_link(&doc, "icon").unwrap();
        assert_eq!(
            root.get("href").and_then(|v| v.as_str()),
            Some("https://stac.example.com/catalog.json"),
        );
        assert_eq!(
            icon.get("href").and_then(|v| v.as_str()),
            Some(ROOT_CATALOG_ICON_HREF),
        );
        assert_eq!(
            icon.get("type").and_then(|v| v.as_str()),
            Some(ROOT_CATALOG_ICON_MEDIA_TYPE),
        );
        let mirror = find_link(&doc, "alternate").unwrap();
        assert_eq!(
            mirror.get("href").and_then(|v| v.as_str()),
            Some(ROOT_CATALOG_ICON_CDN_HREF),
        );
        assert_eq!(
            mirror.get("type").and_then(|v| v.as_str()),
            Some(ROOT_CATALOG_ICON_MEDIA_TYPE),
        );
        assert!(
            find_link(&doc, "parent").is_none(),
            "root catalog must not carry a parent link",
        );
    }

    #[tokio::test]
    async fn top_catalog_stamps_schema_version_only_on_resolved_releases() {
        let data = tempfile::tempdir().unwrap();
        let resolved = "2026-09-23.0";
        let unresolved = "2026-10-21.0";
        for id in [resolved, unresolved] {
            std::fs::create_dir_all(data.path().join("release").join(id)).unwrap();
        }
        let bucket = Bucket::from_url(&format!("file://{}", data.path().display())).unwrap();
        let ids = list_release_ids(&bucket, "release").await.unwrap();
        let schema_versions = HashMap::from([(resolved.to_string(), "2.0.0".to_string())]);

        let out = tempfile::tempdir().unwrap();
        let root_href = "https://stac.example.com";
        let top = build_top_catalog(
            &bucket,
            None,
            &ids,
            &schema_versions,
            root_href,
            false,
            1,
            out.path(),
        )
        .await
        .unwrap();
        save_root_catalog(&top, root_href, out.path()).unwrap();

        let resolved_doc = read_catalog_json(&out.path().join(resolved));
        assert_eq!(resolved_doc["schema:version"], json!("2.0.0"));
        assert_eq!(
            resolved_doc["schema:tag"],
            json!("https://github.com/OvertureMaps/schema/releases/tag/overture-schema-v2.0.0"),
        );
        assert_eq!(
            find_link(&resolved_doc, "describedby").unwrap()["href"],
            "https://github.com/OvertureMaps/schema/releases/download/overture-schema-v2.0.0/overture-schema.json",
        );

        let unresolved_doc = read_catalog_json(&out.path().join(unresolved));
        assert!(unresolved_doc.get("schema:version").is_none());
        assert!(unresolved_doc.get("schema:tag").is_none());
    }

    #[test]
    fn collections_parquet_carries_non_null_collection() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::fs::File;

        let mut item = Item::new("00000");
        item.collection = Some("address".to_string());
        item.geometry = Some(
            serde_json::from_value(json!({
                "type": "Polygon",
                "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]],
            }))
            .unwrap(),
        );

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("collections.parquet");
        write_collections_parquet(&path, vec![item]).unwrap();

        let file = File::open(&path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();

        let mut rows = 0usize;
        let mut nulls = 0usize;
        for batch in reader {
            let batch = batch.unwrap();
            let idx = batch
                .schema()
                .index_of("collection")
                .expect("collection column present in collections.parquet");
            let col = batch.column(idx);
            rows += col.len();
            nulls += col.null_count();
        }
        assert!(rows > 0, "expected at least one row in collections.parquet");
        assert_eq!(nulls, 0, "collection column must have no null values",);
    }

    #[test]
    fn schema_urls_use_package_tag_from_v2_and_geojson_asset_link() {
        assert_eq!(
            schema_tag_url("1.18.0"),
            "https://github.com/OvertureMaps/schema/releases/tag/v1.18.0"
        );
        assert_eq!(
            schema_tag_url("2.0.0"),
            "https://github.com/OvertureMaps/schema/releases/tag/overture-schema-v2.0.0"
        );
        assert_eq!(
            schema_definition_url("2.0.0").as_deref(),
            Some("https://github.com/OvertureMaps/schema/releases/download/overture-schema-v2.0.0/overture-schema.json")
        );
    }

    #[test]
    fn release_and_collection_include_schema_version_and_definition_link() {
        let tmp = tempfile::tempdir().unwrap();
        let mut release = minimal_release("2026-09-23.0");
        release
            .catalog
            .additional_fields
            .insert("release:version".into(), json!("2026-09-23.0"));
        release
            .catalog
            .additional_fields
            .insert("schema:version".into(), json!("2.0.0"));
        release
            .catalog
            .additional_fields
            .insert("schema:tag".into(), json!(schema_tag_url("2.0.0")));
        let mut theme = theme_with_one_item("addresses", "address", "00000");
        theme.type_collections[0]
            .1
            .additional_fields
            .insert("schema:version".into(), json!("2.0.0"));
        release.bundles = vec![theme];

        save_sub_catalog(&release, "https://stac.example.com", tmp.path()).unwrap();

        let release_doc = read_catalog_json(tmp.path());
        assert_eq!(
            find_link(&release_doc, "describedby").unwrap()["type"],
            "application/schema+json"
        );
        let collection = read_json_file(&tmp.path().join("addresses/address/collection.json"));
        assert_eq!(collection["schema:version"], "2.0.0");
        assert_eq!(
            find_link(&collection, "describedby").unwrap()["href"],
            schema_definition_url("2.0.0").unwrap()
        );
    }

    #[test]
    fn older_schema_versions_do_not_advertise_missing_release_assets() {
        let tmp = tempfile::tempdir().unwrap();
        let mut release = minimal_release("2026-08-19.0");
        release
            .catalog
            .additional_fields
            .insert("schema:version".into(), json!("1.18.0"));
        let mut theme = theme_with_one_item("addresses", "address", "00000");
        theme.type_collections[0]
            .1
            .additional_fields
            .insert("schema:version".into(), json!("1.18.0"));
        release.bundles = vec![theme];
        save_sub_catalog(&release, "https://stac.example.com", tmp.path()).unwrap();

        assert!(find_link(&read_catalog_json(tmp.path()), "describedby").is_none());
        let collection = read_json_file(&tmp.path().join("addresses/address/collection.json"));
        assert!(find_link(&collection, "describedby").is_none());
    }
}
