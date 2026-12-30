//! End-to-end integration test for `build_single_release`. Hits the public Overture
//! bucket in debug mode. Marked `#[ignore]` because it's network-dependent and slow —
//! run explicitly with `cargo test -- --ignored`.

use std::fs::File;
use std::path::PathBuf;

use overture_stac::stac::{build_single_release, save_sub_catalog};
use overture_stac::storage::Bucket;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

const TEST_RELEASE: &str = "2026-07-22.0";
const TEST_SCHEMA: &str = "1.18.0";

#[tokio::test]
#[ignore]
async fn build_single_release_debug_mode() {
    let output = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("build_single_release");
    let _ = std::fs::remove_dir_all(&output);

    let bucket = Bucket::from_url("s3://overturemaps-us-west-2").expect("data bucket");
    let extras = Bucket::from_url("s3://overturemaps-extras-us-west-2").expect("extras bucket");

    let catalog = build_single_release(
        &bucket,
        Some(&extras),
        TEST_RELEASE,
        TEST_SCHEMA,
        "Test Release",
        true, // debug — 1 item per collection
        4,
        &output,
    )
    .await
    .expect("build_single_release");

    // Structural assertions on the returned handle.
    assert_eq!(catalog.catalog.id, TEST_RELEASE);
    assert!(!catalog.bundles.is_empty(), "at least one theme processed");

    // Filesystem assertions on the output tree.
    let release_dir = output.join(TEST_RELEASE);
    save_sub_catalog(&catalog, "https://example.com/stac", &release_dir).unwrap();
    assert!(
        release_dir.join("manifest.geojson").exists(),
        "manifest.geojson written"
    );
    assert!(
        release_dir.join("collections.parquet").exists(),
        "collections.parquet written"
    );

    // Every row must carry a non-null `collection`,
    // otherwise overturemaps-py bbox queries return "No data found" for every type.
    let file = File::open(release_dir.join("collections.parquet")).expect("open parquet");
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .expect("parquet reader builder")
        .build()
        .expect("parquet reader");
    let mut rows = 0usize;
    let mut nulls = 0usize;
    for batch in reader {
        let batch = batch.expect("record batch");
        let idx = batch
            .schema()
            .index_of("collection")
            .expect("collection column present in collections.parquet");
        let col = batch.column(idx);
        rows += col.len();
        nulls += col.null_count();
    }
    assert!(rows > 0, "collections.parquet has at least one row");
    assert_eq!(
        nulls, 0,
        "collection column in collections.parquet must have no null values",
    );
}

#[tokio::test]
async fn build_single_release_clamps_out_of_range_wgs84_bbox_across_all_outputs() {
    use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StructArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use serde_json::Value;
    use std::sync::Arc;

    let data_dir = tempfile::tempdir().unwrap();
    let out_dir = tempfile::tempdir().unwrap();
    let release = "2026-12-16.0";
    let fragment = data_dir.path().join(format!(
        "release/{release}/theme=base/type=bathymetry/part-00000-test.parquet"
    ));
    std::fs::create_dir_all(fragment.parent().unwrap()).unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let geo = serde_json::json!({
        "version": "1.0.0",
        "columns": {
            "geometry": {
                "bbox": [-180.000229, -90.5, 180.000015, 90.25],
            }
        }
    });
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "geo".into(),
            Some(geo.to_string()),
        )]))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&fragment).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let bucket = Bucket::from_url(&format!("file://{}", data_dir.path().display())).unwrap();
    let catalog = build_single_release(
        &bucket,
        None,
        release,
        "2.1.0",
        "Test Release",
        false,
        2,
        out_dir.path(),
    )
    .await
    .unwrap();
    let release_dir = out_dir.path().join(release);
    save_sub_catalog(&catalog, "https://example.com/stac", &release_dir).unwrap();

    let expected_bbox = serde_json::json!([-180.0, -90.0, 180.0, 90.0]);

    // 1. STAC item bbox and geometry.
    let item: Value = serde_json::from_slice(
        &std::fs::read(release_dir.join("base/bathymetry/00000/00000.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(item["bbox"], expected_bbox);
    for pt in item["geometry"]["coordinates"][0].as_array().unwrap() {
        let lon = pt[0].as_f64().unwrap();
        let lat = pt[1].as_f64().unwrap();
        assert!(
            (-180.0..=180.0).contains(&lon),
            "item lon out of range: {lon}"
        );
        assert!(
            (-90.0..=90.0).contains(&lat),
            "item lat out of range: {lat}"
        );
    }

    // 2. Collection extent.spatial.bbox.
    let collection: Value = serde_json::from_slice(
        &std::fs::read(release_dir.join("base/bathymetry/collection.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        collection["extent"]["spatial"]["bbox"],
        serde_json::json!([[-180.0, -90.0, 180.0, 90.0]])
    );

    // 3. manifest.geojson.
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(release_dir.join("manifest.geojson")).unwrap())
            .unwrap();
    let feature = &manifest["features"][0];
    assert_eq!(feature["bbox"], expected_bbox);
    for pt in feature["geometry"]["coordinates"][0].as_array().unwrap() {
        let lon = pt[0].as_f64().unwrap();
        let lat = pt[1].as_f64().unwrap();
        assert!(
            (-180.0..=180.0).contains(&lon),
            "manifest lon out of range: {lon}"
        );
        assert!(
            (-90.0..=90.0).contains(&lat),
            "manifest lat out of range: {lat}"
        );
    }

    // 4. collections.parquet (row bbox column and geo footer).
    let pq_path = release_dir.join("collections.parquet");
    let pq_reader = SerializedFileReader::new(File::open(&pq_path).unwrap()).unwrap();
    let pq_geo: Value = pq_reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .find(|kv| kv.key == "geo")
        .and_then(|kv| kv.value.as_deref())
        .map(|s| serde_json::from_str(s).unwrap())
        .unwrap();
    let footer_bbox = pq_geo["columns"]["geometry"]["bbox"].as_array().unwrap();
    assert_eq!(
        footer_bbox
            .iter()
            .map(|v| v.as_f64().unwrap())
            .collect::<Vec<_>>(),
        vec![-180.0, -90.0, 180.0, 90.0]
    );

    let batch = ParquetRecordBatchReaderBuilder::try_new(File::open(&pq_path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let bbox_col = batch
        .column(batch.schema().index_of("bbox").unwrap())
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    for (name, expected) in [
        ("xmin", -180.0),
        ("ymin", -90.0),
        ("xmax", 180.0),
        ("ymax", 90.0),
    ] {
        let vals = bbox_col
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(vals.value(0), expected, "collections.parquet bbox.{name}");
    }
}

/// A changelog file as the data platform writes it: a `bbox` column, no `geo` KV.
/// The second row group is all null.
fn write_changelog_file(path: &std::path::Path) {
    use arrow_array::{ArrayRef, Float64Array, RecordBatch, StructArray};
    use arrow_schema::{DataType, Field};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

    let batch = |values: [[Option<f64>; 2]; 4]| {
        let fields = ["xmin", "xmax", "ymin", "ymax"]
            .into_iter()
            .zip(values)
            .map(|(name, column)| {
                (
                    Arc::new(Field::new(name, DataType::Float64, true)),
                    Arc::new(Float64Array::from(column.to_vec())) as ArrayRef,
                )
            })
            .collect::<Vec<_>>();
        RecordBatch::try_from_iter([("bbox", Arc::new(StructArray::from(fields)) as ArrayRef)])
            .unwrap()
    };
    let rows = batch([
        [Some(1.0), Some(3.0)],
        [Some(2.0), Some(4.0)],
        [Some(10.0), Some(30.0)],
        [Some(20.0), Some(40.0)],
    ]);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    writer.flush().unwrap();
    writer.write(&batch([[None, None]; 4])).unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn build_single_release_lists_the_changelog_files() {
    use serde_json::Value;
    use stac::geoparquet::FromGeoparquet;

    let data_dir = tempfile::tempdir().unwrap();
    let out_dir = tempfile::tempdir().unwrap();
    let release = "2026-12-16.0";
    for partition in [
        "theme=base/type=water/change_type=added",
        "theme=base/type=water/change_type=removed",
        "theme=addresses/type=address/change_type=added",
    ] {
        write_changelog_file(&data_dir.path().join(format!(
            "changelog/{release}/{partition}/part-00007-test.parquet"
        )));
    }

    let bucket = Bucket::from_url(&format!("file://{}", data_dir.path().display())).unwrap();
    let catalog = build_single_release(
        &bucket,
        None,
        release,
        "2.1.0",
        "Test Release",
        false,
        2,
        out_dir.path(),
    )
    .await
    .unwrap();
    let release_dir = out_dir.path().join(release);
    save_sub_catalog(&catalog, "https://example.com/stac", &release_dir).unwrap();

    let read = |path: &str| -> Value {
        serde_json::from_slice(&std::fs::read(release_dir.join(path)).unwrap()).unwrap()
    };
    let base = format!("https://example.com/stac/{release}/changelog");
    let has_link = |doc: &Value, rel: &str, href: &str| {
        doc["links"]
            .as_array()
            .unwrap()
            .iter()
            .any(|link| link["rel"] == rel && link["href"] == href)
    };

    let root = read("catalog.json");
    assert!(has_link(&root, "child", &format!("{base}/collection.json")));

    let collection = read("changelog/collection.json");
    assert_eq!(collection["schema:version"], "2.1.0");
    assert_eq!(
        collection["extent"]["spatial"]["bbox"],
        serde_json::json!([[1.0, 10.0, 4.0, 40.0]])
    );
    assert_eq!(
        collection["assets"]["geoparquet-items"]["href"],
        format!("{base}/items.parquet")
    );
    let description = collection["assets"]["geoparquet-items"]["description"]
        .as_str()
        .unwrap();
    assert!(description.contains("one Item per parquet file"));
    assert!(description.contains("change_type and area"));
    assert_eq!(
        collection["summaries"],
        serde_json::json!({
            "theme": ["addresses", "base"],
            "feature_type": ["address", "water"],
            "change_type": ["added", "removed"],
        })
    );
    assert!(!collection["links"]
        .as_array()
        .unwrap()
        .iter()
        .any(|link| link["rel"] == "describedby"));
    let id = "base-water-added-00007";
    assert!(has_link(
        &collection,
        "item",
        &format!("{base}/{id}/{id}.json")
    ));

    let item = read(&format!("changelog/{id}/{id}.json"));
    assert_eq!(item["bbox"], serde_json::json!([1.0, 10.0, 4.0, 40.0]));
    assert_eq!(item["collection"], "changelog");
    assert_eq!(item["properties"]["theme"], "base");
    assert_eq!(item["properties"]["feature_type"], "water");
    assert_eq!(item["properties"]["change_type"], "added");
    assert_eq!(item["properties"]["num_rows"], 4);

    let index = ParquetRecordBatchReaderBuilder::try_new(
        File::open(release_dir.join("changelog/items.parquet")).unwrap(),
    )
    .unwrap();
    assert_eq!(index.metadata().file_metadata().num_rows(), 3);
    let kv = index
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap();
    for key in ["geo", "stac-geoparquet"] {
        assert!(kv.iter().any(|kv| kv.key == key), "index lacks {key}");
    }
    // No `assets` here: a `file://` data bucket has no cloud hrefs.
    for column in ["id", "geometry", "bbox", "feature_type"] {
        assert!(
            index.schema().column_with_name(column).is_some(),
            "{column}"
        );
    }
    let indexed = stac::ItemCollection::from_geoparquet_bytes(
        std::fs::read(release_dir.join("changelog/items.parquet")).unwrap(),
    )
    .unwrap();
    assert_eq!(indexed.items.len(), 3);
    let indexed_item = indexed.items.iter().find(|item| item.id == id).unwrap();
    assert_eq!(
        serde_json::to_value(&indexed_item.links).unwrap(),
        item["links"]
    );

    // Clients read collections.parquet rows as data files. With no data in this
    // release, changelog rows are the only thing that could create it.
    assert!(!release_dir.join("collections.parquet").exists());
}
