use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use datafusion::catalog::TableProvider as _;
use datafusion::common::arrow::temporal_conversions::timestamp_ns_to_datetime;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use scandal::cache::{MemoryKvCache, PlanCacheIdentity, ScanKvCache};

use super::{ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider};
use crate::exec::ScandalExec;

#[test]
fn object_identity_from_meta_carries_version_tokens() -> Result<(), Box<dyn std::error::Error>> {
    let location = ObjectPath::from("warehouse/part-0001.parquet");
    let t1 = timestamp_ns_to_datetime(1_700_000_000_123_456_789)
        .ok_or("invalid timestamp")?
        .and_utc();
    let t2 = timestamp_ns_to_datetime(1_700_000_001_123_456_789)
        .ok_or("invalid timestamp")?
        .and_utc();

    let meta_etag_a = ObjectMeta {
        location: location.clone(),
        last_modified: t1,
        size: 4096,
        e_tag: Some("\"etag-v1\"".to_string()),
        version: None,
    };
    let meta_etag_b = ObjectMeta {
        e_tag: Some("\"etag-v2\"".to_string()),
        ..meta_etag_a.clone()
    };
    let object_identity_from_meta =
        |meta: &ObjectMeta| ScandalObjectEntry::from_object_meta(meta).object_identity();
    let id_a = object_identity_from_meta(&meta_etag_a);
    let id_b = object_identity_from_meta(&meta_etag_b);
    assert!(id_a.version.as_ref().is_some_and(|v| !v.is_empty()));
    assert_ne!(id_a, id_b);

    // Even the same token cannot alias a conditional read after the
    // caller explicitly replaces metadata with an opaque assertion.
    let asserted = ScandalObjectEntry::from_object_meta(&meta_etag_a)
        .with_version(id_a.version.clone().ok_or("missing ETag token")?);
    assert_ne!(asserted.object_identity(), id_a);
    assert!(asserted.revision().is_none());

    let meta_lm_a = ObjectMeta {
        location: location.clone(),
        last_modified: t1,
        size: 4096,
        e_tag: None,
        version: None,
    };
    let meta_lm_b = ObjectMeta {
        last_modified: t2,
        ..meta_lm_a.clone()
    };
    let meta_lm_size = ObjectMeta {
        size: 8192,
        ..meta_lm_a.clone()
    };
    let id_lm_a = object_identity_from_meta(&meta_lm_a);
    let id_lm_b = object_identity_from_meta(&meta_lm_b);
    let id_lm_size = object_identity_from_meta(&meta_lm_size);
    assert!(id_lm_a.version.is_none());
    assert!(id_lm_b.version.is_none());
    assert!(id_lm_size.version.is_none());

    let unversioned_entry = ScandalObjectEntry::with_size(location, 4096);
    assert!(
        unversioned_entry.object_identity().version.is_none(),
        "entries without ObjectMeta or explicit version must fail closed (version: None)"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_provider_forwards_kv_cache_and_versioned_object_identity_to_exec()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4]))],
    )?;
    let mut pq_bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut pq_bytes, Arc::clone(&schema), None)?;
    writer.write(&batch)?;
    writer.close()?;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let obj_path = ObjectPath::from("kv_forward.parquet");
    let file_len = u64::try_from(pq_bytes.len())?;
    store
        .put(&obj_path, PutPayload::from_bytes(Bytes::from(pq_bytes)))
        .await?;

    let kv = Arc::new(ScanKvCache::new(Arc::new(MemoryKvCache::new(
        4 * 1024 * 1024,
    ))));
    let cfg = ScandalTableConfig::new().with_kv_cache(Arc::clone(&kv));

    // Passing `with_size` without an explicit version still resolves version metadata via HEAD.
    let provider = ScandalTableProvider::try_from_object_store(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        Arc::clone(&store),
        [ScandalObjectEntry::with_size(obj_path, file_len)],
        cfg,
    )
    .await?;

    let ctx = SessionContext::new();
    let plan_exec = provider.scan(&ctx.state(), None, &[], None).await?;
    let scandal_exec = (plan_exec.as_ref() as &dyn std::any::Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;
    let attached_kv = scandal_exec
        .kv_cache()
        .ok_or("expected attached kv_cache")?;
    assert!(Arc::ptr_eq(attached_kv, &kv));

    let opened = scandal_exec.open_plan_with_zone_cols(&[])?;
    let ids: Vec<PlanCacheIdentity> = opened
        .expanded_parts()
        .await?
        .iter()
        .filter_map(|part| part.cache_identity())
        .collect();
    assert!(
        !ids.is_empty(),
        "lowered Parquet plan from ScandalExec must carry PlanCacheIdentity"
    );
    for id in &ids {
        assert_eq!(id.format_tag, "parquet");
        assert!(
            id.has_version_token(),
            "ObjectMeta-backed plan identity must carry a non-empty version token"
        );
    }
    Ok(())
}
