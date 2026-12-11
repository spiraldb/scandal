# Caching

ScanDAL can keep scan work across queries, processes and machines in a tiered key-value cache. A host configures the tiers it wants: memory, a local disk, and a shared object store such as an S3 Express One Zone directory bucket or a GCS zonal bucket. With no configuration, nothing is cached.

## What gets cached

Every entry is keyed by the immutable identity of the data it came from (object, version or ETag, row range, delete set), so an entry never goes stale. Keys live in five namespaces (`crates/scandal/src/cache/mod.rs`):

| Namespace | Holds | Group |
| --- | --- | --- |
| `Metadata` | Footers, schemas, zone maps | `NamespaceSet::RAW` |
| `Block` | Raw byte blocks | `NamespaceSet::RAW` |
| `PredicateBitmap` | Rows that pass one filter conjunct | `NamespaceSet::DERIVED` |
| `ScanResult` | A fragment's projected or grouped output | `NamespaceSet::DERIVED` |
| `AggregatePartial` | A fragment's partial aggregates | `NamespaceSet::DERIVED` |

Derived entries are cached only for deterministic expressions. Host and plugin functions are never part of a key, and every derived key includes `EVAL_SEMANTICS_EPOCH`, so an evaluation fix invalidates old entries (`crates/scandal/src/cache/fingerprint.rs`). The admission policy (`CostBenefitPolicy` by default) decides which candidates are worth storing.

## Configuring tiers

Tiers are listed fastest first. A lookup tries each tier that holds the key's namespace and stops at the first hit. A hit in a slower tier is copied into faster tiers that accept promotions. A write goes to every tier that accepts it. A failing tier counts as a miss and never fails a query.

```rust
use std::sync::Arc;

use scandal::cache::NamespaceSet;
use scandal::host::kv_cache::{KvCacheConfig, TierBackend, TierConfig};
use scandal::runtime::ScanRuntime;

let config = KvCacheConfig::memory(512 << 20)
    // Local NVMe: survives restarts, holds everything up to 8 MiB per entry.
    .with_tier(
        TierConfig::new(
            "nvme",
            TierBackend::LocalDisk { path: "/mnt/nvme/scandal".into(), capacity_bytes: 200 << 30 },
        )
        .with_max_entry_bytes(8 << 20),
    )
    // Shared zonal bucket: derived results only, expiring within a day.
    .with_tier(
        TierConfig::new(
            "zonal-bucket",
            TierBackend::ObjectStore {
                store: bucket, // an Arc<dyn ObjectStore> the host built with its credentials
                prefix: "org-a/kv".to_owned(),
                max_ttl_secs: 86_400,
            },
        )
        .with_namespaces(NamespaceSet::DERIVED)
        .with_max_entry_bytes(4 << 20),
    );

let runtime = ScanRuntime::builder().with_kv_cache_config(&config)?.build();
```

`ScanRuntime` drives cache writes and sweeps object-store tiers while it lives. Per-tier hits, misses, errors, writes and promotions are in `runtime.kv_cache_tier_stats()`. Without a runtime, `KvCacheConfig::build()` returns a `BuiltKvCache`: pass `scan_cache()` to `ScandalTableConfig::with_kv_cache`, and keep the guards from `scan_cache().spawn_scoped_background_writer(..)` and `spawn_sweeper(..)` alive.

Each `TierConfig` takes:

| Setting | Meaning |
| --- | --- |
| `with_namespaces` | Namespaces the tier holds; `ALL` by default |
| `with_max_entry_bytes` | Larger values skip the tier |
| `with_ttl_secs` | Caps each entry's lifetime and is the default for writes that set none |
| `with_promote_on_hit` | Whether hits in slower tiers are copied in; on by default |

### Backends

| Backend | Survives restart | Shared | Notes |
| --- | --- | --- | --- |
| `Memory` | No | No | S3-FIFO; a fifth of capacity is reserved for metadata, bitmaps and partials |
| `LocalDisk` | Yes | No | One process per directory; least-recently-used eviction at `capacity_bytes`; checksums and expiry checked on read |
| `ObjectStore` | Yes | Every process on the prefix | Must have `max_ttl_secs`; self-expiring, see below |
| `Custom` | Depends | Depends | Any `KvCache` the host built |

The local-disk tier does blocking file I/O inside its futures, about one NVMe access per call. Give it a dedicated volume and a `max_entry_bytes` of a few MiB.

## Self-expiring object-store tiers

An object-store tier never keeps an entry longer than `max_ttl_secs`, enforced three ways (`crates/scandal/src/host/kv_cache/object_store/mod.rs`):

1. **On read.** Each object records its absolute expiry and a checksum. Readers refuse and delete expired or corrupt objects.
2. **Bucket lifecycle rule.** Every write is capped at `max_ttl_secs`, so a rule that deletes objects under the tier's root after `lifecycle_expiration_days()` days removes all of them.
3. **Sweeper.** `ScanRuntime` (or `BuiltKvCache::spawn_sweeper`) deletes objects older than `max_ttl_secs`, hourly by default (`KvCacheConfig::with_sweep`). It covers stores without lifecycle rules.

Objects live under `<prefix>/scandal-kv-v1/<namespace>/<key>`; `ObjectStoreKvCache::root()` returns that root.

### S3 Express One Zone

Build the store with `object_store`'s `aws` feature and `AmazonS3Builder::with_s3_express(true)`, using the directory bucket's name (`name--<az-id>--x-s3`). Add an expiration rule on the root:

```json
{
  "Rules": [
    {
      "ID": "scandal-kv-expiry",
      "Status": "Enabled",
      "Filter": { "Prefix": "org-a/kv/scandal-kv-v1/" },
      "Expiration": { "Days": 1 }
    }
  ]
}
```

```sh
aws s3api put-bucket-lifecycle-configuration \
  --bucket my-cache--use1-az4--x-s3 \
  --lifecycle-configuration file://lifecycle.json
```

### Google Cloud Storage

Build the store with `object_store`'s `gcp` feature (`GoogleCloudStorageBuilder`). Where the bucket type supports lifecycle rules, add:

```json
{
  "rule": [
    {
      "action": { "type": "Delete" },
      "condition": { "age": 1, "matchesPrefix": ["org-a/kv/scandal-kv-v1/"] }
    }
  ]
}
```

```sh
gcloud storage buckets update gs://my-cache --lifecycle-file=lifecycle.json
```

Set `Days` or `age` to `lifecycle_expiration_days()`. Lifecycle deletion runs asynchronously, typically within a day, which is why readers check expiry themselves. If the bucket type has no lifecycle rules, keep the sweeper on.

## Tenancy

Everything under one object-store prefix is readable by every process that writes there. Give each tenant its own prefix, and scope the tier's credential to it. A memory or disk tier belongs to one process and should serve one tenant.
