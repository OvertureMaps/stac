//! Object-store and HTTP I/O layer.
//!
//! - [`bucket`]: cloud-agnostic bucket handle over `object_store` (S3, GCS, Azure, file, HTTP).
//! - [`parquet`]: fast fragment-metadata reader over `object_store`.
//! - [`http`]: HTTP fetches against a published STAC catalog.
//!
//! Everything callers commonly need is re-exported at this level.

pub mod bucket;
pub mod http;
pub mod parquet;

pub use bucket::{
    delete_prefix, get_json, get_json_optional, list_all, list_top_level, list_top_level_files,
    put_bytes, put_json, upload_directory, Bucket, TopLevelFile,
};
pub use http::{fetch_schema_version, resolve_schema_version_from_calendar, RELEASE_CALENDAR_URL};
pub use parquet::{
    read_bbox_stats, read_fragment, resolve_schema_version_from_parquet, FragmentInfo,
};
