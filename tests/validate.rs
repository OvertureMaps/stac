//! Integration tests for `overture-stac validate`.
//!
//! Fixture-based; runs offline by disabling schema checks (which would fetch
//! JSON schemas over HTTPS). Link integrity and Overture rules are exercised
//! directly against hand-crafted broken/clean catalogs.

use std::fs;
use std::path::Path;

use overture_stac::stac::{
    validate_catalog, validate_catalog_uri, validate_url, FailureKind, ValidateOptions,
};
use serde_json::{json, Value};

const BASE_URL: &str = "https://test.example/";

fn no_schema() -> ValidateOptions {
    ValidateOptions {
        check_schema: false,
        check_links: true,
        check_overture_rules: true,
    }
}

fn write_json(path: &Path, value: &Value) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

fn write_root(dir: &Path, extra_links: Vec<Value>) {
    let mut links = vec![json!({
        "rel": "self",
        "href": format!("{BASE_URL}catalog.json"),
        "type": "application/json",
    })];
    links.extend(extra_links);
    write_json(
        &dir.join("catalog.json"),
        &json!({
            "type": "Catalog",
            "id": "Overture Releases",
            "description": "root",
            "stac_version": "1.1.0",
            "links": links,
        }),
    );
}

#[tokio::test]
async fn clean_minimal_catalog_passes() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(tmp.path(), vec![]);
    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    assert!(
        report.is_ok(),
        "clean fixture should pass, got: {:?}",
        report.failures
    );
    assert_eq!(report.files_checked, 1);
}

#[tokio::test]
async fn parquet_index_link_is_checked_locally_and_in_bucket_mode() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(
        tmp.path(),
        vec![json!({
            "rel": "index",
            "href": format!("{BASE_URL}collections.parquet"),
            "type": "application/vnd.apache.parquet",
        })],
    );
    let uri = url::Url::from_directory_path(tmp.path()).unwrap();
    let index = tmp.path().join("collections.parquet");
    fs::write(&index, b"PAR1").unwrap();

    for report in [
        validate_catalog(tmp.path(), 2, no_schema()).await.unwrap(),
        validate_catalog_uri(uri.as_str(), 2, no_schema())
            .await
            .unwrap(),
    ] {
        assert!(report.is_ok(), "{:?}", report.failures);
        assert_eq!(report.files_checked, 1, "index is not a JSON document");
    }

    fs::remove_file(index).unwrap();
    for report in [
        validate_catalog(tmp.path(), 2, no_schema()).await.unwrap(),
        validate_catalog_uri(uri.as_str(), 2, no_schema())
            .await
            .unwrap(),
    ] {
        assert!(report.failures.iter().any(|failure| {
            matches!(failure.kind, FailureKind::Link)
                && (failure.location.contains("collections.parquet")
                    || failure.message.contains("collections.parquet"))
        }));
    }

    let options = ValidateOptions {
        check_links: false,
        ..no_schema()
    };
    assert!(validate_catalog_uri(uri.as_str(), 2, options)
        .await
        .unwrap()
        .is_ok());
}

#[tokio::test]
async fn remote_parquet_index_uses_head_and_reports_missing_files() {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    for index_exists in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let root_url = format!("http://{}/catalog.json", listener.local_addr().unwrap());
        let base = root_url.trim_end_matches("catalog.json");
        let catalog = json!({
            "type": "Catalog",
            "id": "test",
            "description": "test",
            "stac_version": "1.1.0",
            "links": [
                {"rel": "self", "href": root_url, "type": "application/json"},
                {"rel": "index", "href": format!("{base}collections.parquet"), "type": "application/vnd.apache.parquet"},
            ],
        })
        .to_string();
        let server = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut requests = Vec::new();
            while requests.len() < 2 {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "timed out waiting for request");
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(err) => panic!("accept failed: {err}"),
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let (status, body) = if request.starts_with("GET /catalog.json ") {
                    ("200 OK", catalog.as_str())
                } else if request.starts_with("HEAD /collections.parquet ") && index_exists {
                    ("200 OK", "")
                } else {
                    ("404 Not Found", "")
                };
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
                requests.push(request);
            }
            requests
        });

        let report = validate_url(&root_url, 2, no_schema()).await.unwrap();
        let requests = server.join().unwrap();
        assert!(requests[0].starts_with("GET /catalog.json "));
        assert!(requests[1].starts_with("HEAD /collections.parquet "));
        assert_eq!(report.files_checked, 1);
        assert_eq!(report.is_ok(), index_exists, "{:?}", report.failures);
        assert!(report
            .failures
            .iter()
            .all(|failure| matches!(failure.kind, FailureKind::Link)));
    }
}

#[tokio::test]
async fn broken_child_link_is_caught() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(
        tmp.path(),
        vec![json!({
            "rel": "child",
            "href": format!("{BASE_URL}missing/catalog.json"),
            "type": "application/json",
        })],
    );
    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    let link_failures: Vec<_> = report
        .failures
        .iter()
        .filter(|f| matches!(f.kind, FailureKind::Link))
        .collect();
    assert_eq!(
        link_failures.len(),
        1,
        "expected exactly one link failure: {:?}",
        report.failures
    );
    assert!(link_failures[0].message.contains("missing/catalog.json"));
}

#[tokio::test]
async fn schema_version_null_is_caught_on_release_catalog() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(
        tmp.path(),
        vec![json!({
            "rel": "child",
            "href": format!("{BASE_URL}2026-08-19.0/catalog.json"),
            "type": "application/json",
        })],
    );
    write_json(
        &tmp.path().join("2026-08-19.0").join("catalog.json"),
        &json!({
            "type": "Catalog",
            "id": "2026-08-19.0",
            "description": "release",
            "stac_version": "1.1.0",
            "release:version": "2026-08-19.0",
            "schema:version": Value::Null,
            "schema:tag": "https://github.com/OvertureMaps/schema/releases/tag/vNone",
            "links": [
                {"rel": "self", "href": format!("{BASE_URL}2026-08-19.0/catalog.json"), "type": "application/json"},
            ],
        }),
    );
    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    let overture: Vec<_> = report
        .failures
        .iter()
        .filter(|f| matches!(f.kind, FailureKind::OvertureRule))
        .collect();
    assert!(
        overture
            .iter()
            .any(|f| f.message.contains("schema:version is null")),
        "missing schema:version-null failure: {:?}",
        report.failures
    );
    assert!(
        overture.iter().any(|f| f.message.contains("vNone")),
        "missing vNone tag failure: {:?}",
        report.failures
    );
}

#[tokio::test]
async fn unresolved_release_and_collections_can_be_validated() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(tmp.path(), vec![]);
    let release = "2026-11-18.0";
    write_json(
        &tmp.path().join(release).join("catalog.json"),
        &json!({
            "type": "Catalog", "id": release, "release:version": release,
            "links": [{"rel": "self", "href": format!("{BASE_URL}{release}/catalog.json")}],
        }),
    );
    write_json(
        &tmp.path().join(release).join("addresses/catalog.json"),
        &json!({
            "type": "Catalog", "id": "addresses",
            "links": [{"rel": "parent", "href": format!("{BASE_URL}{release}/catalog.json")}],
        }),
    );
    write_json(
        &tmp.path()
            .join(release)
            .join("addresses/address/collection.json"),
        &json!({
            "type": "Collection", "id": "address",
            "links": [{"rel": "parent", "href": format!("{BASE_URL}{release}/addresses/catalog.json")}],
        }),
    );
    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    assert!(report.is_ok(), "{:?}", report.failures);
}

#[tokio::test]
async fn item_missing_aws_asset_is_caught() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(tmp.path(), vec![]);
    write_json(
        &tmp.path().join("item.json"),
        &json!({
            "type": "Feature",
            "id": "bad-item",
            "stac_version": "1.1.0",
            "bbox": [0.0, 0.0, 1.0, 1.0],
            "geometry": {"type": "Point", "coordinates": [0.5, 0.5]},
            "properties": {"datetime": "2026-08-19T00:00:00Z"},
            "assets": {
                "azure": {
                    "href": "https://azure.example/x.parquet",
                    "storage:refs": ["azure"],
                },
            },
            "links": [{"rel": "self", "href": format!("{BASE_URL}item.json"), "type": "application/geo+json"}],
        }),
    );
    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    assert!(
        report
            .failures
            .iter()
            .any(|f| matches!(f.kind, FailureKind::OvertureRule)
                && f.message.contains("missing 'aws' asset")),
        "expected missing-aws-asset failure: {:?}",
        report.failures
    );
}

#[tokio::test]
async fn bad_bbox_and_bad_license_are_caught() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(tmp.path(), vec![]);

    // Item with xmin > xmax.
    write_json(
        &tmp.path().join("item.json"),
        &json!({
            "type": "Feature",
            "id": "bad-bbox",
            "stac_version": "1.1.0",
            "bbox": [5.0, 0.0, 1.0, 1.0],
            "geometry": {"type": "Point", "coordinates": [3.0, 0.5]},
            "properties": {"datetime": "2026-08-19T00:00:00Z"},
            "assets": {
                "aws": {"href": "https://x", "storage:refs": ["aws"]},
                "azure": {"href": "https://y", "storage:refs": ["azure"]},
            },
            "links": [{"rel": "self", "href": format!("{BASE_URL}item.json"), "type": "application/geo+json"}],
        }),
    );

    // Collection with license 'MIT' (not in allowed set).
    write_json(
        &tmp.path().join("collection.json"),
        &json!({
            "type": "Collection",
            "id": "bad-license",
            "description": "bad",
            "stac_version": "1.1.0",
            "license": "MIT",
            "extent": {"spatial": {"bbox": [[-180,-90,180,90]]}, "temporal": {"interval": [[null,null]]}},
            "links": [{"rel": "self", "href": format!("{BASE_URL}collection.json"), "type": "application/json"}],
        }),
    );

    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    let overture: Vec<&str> = report
        .failures
        .iter()
        .filter(|f| matches!(f.kind, FailureKind::OvertureRule))
        .map(|f| f.message.as_str())
        .collect();
    assert!(
        overture.iter().any(|m| m.contains("bbox xmin > xmax")),
        "{overture:?}"
    );
    assert!(
        overture.iter().any(|m| m.contains("license 'MIT'")),
        "{overture:?}"
    );
}

#[tokio::test]
async fn out_of_range_wgs84_bboxes_are_caught() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(tmp.path(), vec![]);

    write_json(
        &tmp.path().join("bad-lon-item.json"),
        &json!({
            "type": "Feature",
            "id": "bad-lon",
            "stac_version": "1.1.0",
            "bbox": [-180.000229, -90.0, 180.000015, 90.0],
            "geometry": {"type": "Point", "coordinates": [0.0, 0.0]},
            "properties": {"datetime": "2026-12-16T00:00:00Z"},
            "assets": {
                "aws": {"href": "https://x", "storage:refs": ["aws"]},
                "azure": {"href": "https://y", "storage:refs": ["azure"]},
            },
            "links": [{"rel": "self", "href": format!("{BASE_URL}bad-lon-item.json"), "type": "application/geo+json"}],
        }),
    );

    write_json(
        &tmp.path().join("bad-lat-item.json"),
        &json!({
            "type": "Feature",
            "id": "bad-lat",
            "stac_version": "1.1.0",
            "bbox": [-10.0, -90.1, 10.0, 90.1],
            "geometry": {"type": "Point", "coordinates": [0.0, 0.0]},
            "properties": {"datetime": "2026-12-16T00:00:00Z"},
            "assets": {
                "aws": {"href": "https://x", "storage:refs": ["aws"]},
                "azure": {"href": "https://y", "storage:refs": ["azure"]},
            },
            "links": [{"rel": "self", "href": format!("{BASE_URL}bad-lat-item.json"), "type": "application/geo+json"}],
        }),
    );

    write_json(
        &tmp.path().join("boundary-item.json"),
        &json!({
            "type": "Feature",
            "id": "boundary-ok",
            "stac_version": "1.1.0",
            "bbox": [-180.0, -90.0, 180.0, 90.0],
            "geometry": {"type": "Point", "coordinates": [0.0, 0.0]},
            "properties": {"datetime": "2026-12-16T00:00:00Z"},
            "assets": {
                "aws": {"href": "https://x", "storage:refs": ["aws"]},
                "azure": {"href": "https://y", "storage:refs": ["azure"]},
            },
            "links": [{"rel": "self", "href": format!("{BASE_URL}boundary-item.json"), "type": "application/geo+json"}],
        }),
    );

    write_json(
        &tmp.path().join("bad-extent-collection.json"),
        &json!({
            "type": "Collection",
            "id": "bad-extent",
            "description": "bad extent",
            "stac_version": "1.1.0",
            "license": "ODbL-1.0",
            "extent": {
                "spatial": {
                    "bbox": [
                        [-180.0, -90.0, 180.0, 90.0],
                        [-180.0, -90.0, 180.000015, 90.0]
                    ]
                },
                "temporal": {"interval": [[null, null]]}
            },
            "links": [{"rel": "self", "href": format!("{BASE_URL}bad-extent-collection.json"), "type": "application/json"}],
        }),
    );

    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    let overture: Vec<(&str, &str)> = report
        .failures
        .iter()
        .filter(|f| matches!(f.kind, FailureKind::OvertureRule))
        .map(|f| (f.location.as_str(), f.message.as_str()))
        .collect();

    assert!(
        overture
            .iter()
            .any(|(loc, msg)| loc.ends_with("bad-lon-item.json") && msg.contains("[-180, 180]")),
        "{overture:?}"
    );
    assert!(
        overture
            .iter()
            .any(|(loc, msg)| loc.ends_with("bad-lat-item.json") && msg.contains("[-90, 90]")),
        "{overture:?}"
    );
    assert!(
        overture.iter().any(|(loc, msg)| {
            loc.ends_with("bad-extent-collection.json")
                && msg.contains("extent.spatial.bbox[1]")
                && msg.contains("[-180, 180]")
        }),
        "{overture:?}"
    );
    assert!(
        !overture
            .iter()
            .any(|(loc, _)| loc.ends_with("boundary-item.json")),
        "boundary item should not fail: {overture:?}"
    );
}

/// End-to-end against real Overture prod (CDN). Ignored by default —
/// network-dependent, hits the CDN. Run explicitly with `cargo test -- --ignored`.
#[tokio::test]
#[ignore]
async fn remote_validate_against_overture_prod_completes() {
    use overture_stac::stac::validate_url;
    let opts = ValidateOptions {
        check_schema: false,
        check_links: true,
        check_overture_rules: true,
    };
    let report = validate_url("https://stac.overturemaps.org/catalog.json", 8, opts)
        .await
        .expect("crawl should not error");
    assert!(
        report.files_checked > 0,
        "expected at least the root document to be checked"
    );
}

/// End-to-end against real Overture prod (bucket source of truth via
/// object_store anonymous S3). Ignored by default. Requires unset AWS creds
/// (or set AWS_ACCESS_KEY_ID='' to force the anonymous branch of Bucket::from_url).
#[tokio::test]
#[ignore]
async fn bucket_validate_against_overture_prod_completes() {
    use overture_stac::stac::validate_catalog_uri;
    let opts = ValidateOptions {
        check_schema: false,
        check_links: true,
        check_overture_rules: true,
    };
    let report = validate_catalog_uri("s3://overturemaps-extras-us-west-2/stac/", 8, opts)
        .await
        .expect("crawl should not error");
    assert!(
        report.files_checked > 0,
        "expected at least the root document to be checked"
    );
}

#[tokio::test]
async fn pmtiles_link_wrong_media_type_is_caught() {
    let tmp = tempfile::tempdir().unwrap();
    write_root(tmp.path(), vec![]);
    write_json(
        &tmp.path().join("theme.json"),
        &json!({
            "type": "Catalog",
            "id": "buildings",
            "description": "theme",
            "stac_version": "1.1.0",
            "links": [
                {"rel": "self", "href": format!("{BASE_URL}theme.json"), "type": "application/json"},
                {"rel": "pmtiles", "href": "https://tiles.example/x.pmtiles", "type": "application/json"},
            ],
        }),
    );
    let report = validate_catalog(tmp.path(), 2, no_schema()).await.unwrap();
    assert!(
        report
            .failures
            .iter()
            .any(|f| matches!(f.kind, FailureKind::OvertureRule)
                && f.message.contains("pmtiles link has media type")),
        "expected pmtiles-media-type failure: {:?}",
        report.failures
    );
}
