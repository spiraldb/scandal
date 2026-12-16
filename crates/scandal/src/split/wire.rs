//! Versioned, format-agnostic distributed split wire format (`SplitDescriptor`, `SplitManifest`).
//!
//! Enables a coordinator `Splitter` to serialize balanced `Split` assignments to JSON
//! and ship them to remote workers, where [`FormatRegistry`] reconstructs executable
//! `Split` plans via registered [`SplitFormatOpener`] implementations.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::Plan;
use crate::split::Split;

/// Current wire format version for [`SplitDescriptor`] and [`SplitManifest`].
pub const SPLIT_WIRE_VERSION: u32 = 1;

/// Format-agnostic descriptor for a single data object (file/fragment) within a split.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitObjectDescriptor {
    /// Format identifier (e.g. `"vortex"`, `"parquet"`).
    pub format: String,
    /// Object URI or path.
    pub uri: String,
    /// Known byte length of the object, if available.
    pub size_bytes: Option<u64>,
    /// Known total row count of the object, if available.
    pub row_count: Option<u64>,
    /// Optional format-specific key-value metadata.
    #[cfg_attr(feature = "serde", serde(default))]
    pub metadata: BTreeMap<String, String>,
}

/// Format-agnostic descriptor for a delete file/source associated with a split.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitDeleteDescriptor {
    /// Delete format identifier.
    pub format: String,
    /// Delete object URI or path.
    pub uri: String,
    /// Known row count of the delete source, if available.
    pub row_count: Option<u64>,
    /// Optional format-specific key-value metadata.
    #[cfg_attr(feature = "serde", serde(default))]
    pub metadata: BTreeMap<String, String>,
}

/// Serializable descriptor for a single balanced [`Split`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitDescriptor {
    /// Wire format version (must equal [`SPLIT_WIRE_VERSION`]).
    pub version: u32,
    /// Inclusive start of the global ordinal row range in the root `Plan`.
    pub root_row_start: u64,
    /// Exclusive end of the global ordinal row range in the root `Plan`.
    pub root_row_end: u64,
    /// Estimated surviving rows in this split.
    pub estimated_live_rows: u64,
    /// Data objects covered by this split.
    #[cfg_attr(feature = "serde", serde(default))]
    pub objects: Vec<SplitObjectDescriptor>,
    /// Delete sources associated with this split.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deletes: Vec<SplitDeleteDescriptor>,
}

impl SplitDescriptor {
    /// Creates a new [`SplitDescriptor`] at [`SPLIT_WIRE_VERSION`].
    #[must_use]
    pub fn new(
        root_row_range: Range<u64>,
        estimated_live_rows: u64,
        objects: Vec<SplitObjectDescriptor>,
        deletes: Vec<SplitDeleteDescriptor>,
    ) -> Self {
        Self {
            version: SPLIT_WIRE_VERSION,
            root_row_start: root_row_range.start,
            root_row_end: root_row_range.end,
            estimated_live_rows,
            objects,
            deletes,
        }
    }

    /// Returns the global ordinal row range `[root_row_start..root_row_end)`.
    #[must_use]
    pub const fn root_row_range(&self) -> Range<u64> {
        self.root_row_start..self.root_row_end
    }

    /// Serializes this descriptor to a JSON string.
    #[cfg(feature = "serde")]
    pub fn to_json_string(&self) -> VortexResult<String> {
        serde_json::to_string(self)
            .map_err(|e| vortex_error::vortex_err!("failed to serialize SplitDescriptor: {e}"))
    }

    /// Deserializes a [`SplitDescriptor`] from a JSON string, validating its version.
    #[cfg(feature = "serde")]
    pub fn from_json_str(json: &str) -> VortexResult<Self> {
        let desc: Self = serde_json::from_str(json)
            .map_err(|e| vortex_error::vortex_err!("failed to deserialize SplitDescriptor: {e}"))?;
        if desc.version != SPLIT_WIRE_VERSION {
            vortex_bail!(
                "unsupported SplitDescriptor version {} (expected {})",
                desc.version,
                SPLIT_WIRE_VERSION
            );
        }
        Ok(desc)
    }
}

/// Versioned collection of [`SplitDescriptor`]s produced by a coordinator `Splitter`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitManifest {
    /// Wire format version (must equal [`SPLIT_WIRE_VERSION`]).
    pub version: u32,
    /// Ordered list of split descriptors.
    pub splits: Vec<SplitDescriptor>,
}

impl SplitManifest {
    /// Creates a new [`SplitManifest`] at [`SPLIT_WIRE_VERSION`].
    #[must_use]
    pub fn new(splits: Vec<SplitDescriptor>) -> Self {
        Self {
            version: SPLIT_WIRE_VERSION,
            splits,
        }
    }

    /// Builds a [`SplitManifest`] from a slice of [`Split`]s.
    #[must_use]
    pub fn from_splits(splits: &[Split]) -> Self {
        Self::new(splits.iter().map(Split::descriptor).collect())
    }

    /// Serializes this manifest to a JSON string.
    #[cfg(feature = "serde")]
    pub fn to_json_string(&self) -> VortexResult<String> {
        serde_json::to_string(self)
            .map_err(|e| vortex_error::vortex_err!("failed to serialize SplitManifest: {e}"))
    }

    /// Deserializes a [`SplitManifest`] from a JSON string, validating its version.
    #[cfg(feature = "serde")]
    pub fn from_json_str(json: &str) -> VortexResult<Self> {
        let manifest: Self = serde_json::from_str(json)
            .map_err(|e| vortex_error::vortex_err!("failed to deserialize SplitManifest: {e}"))?;
        if manifest.version != SPLIT_WIRE_VERSION {
            vortex_bail!(
                "unsupported SplitManifest version {} (expected {})",
                manifest.version,
                SPLIT_WIRE_VERSION
            );
        }
        Ok(manifest)
    }
}

/// Format-specific opener used by [`FormatRegistry`] to reconstruct a [`Plan`] from a
/// [`SplitObjectDescriptor`] on a remote worker.
pub trait SplitFormatOpener: Send + Sync + fmt::Debug {
    /// Format identifier handled by this opener (e.g. `"vortex"`, `"parquet"`).
    fn format(&self) -> &str;

    /// Opens `object` scoped to `row_range` and returns an executable [`Plan`].
    fn open(&self, object: &SplitObjectDescriptor, row_range: Range<u64>) -> VortexResult<Arc<Plan>>;
}

/// Registry mapping format identifiers to [`SplitFormatOpener`] implementations.
#[derive(Debug, Default)]
pub struct FormatRegistry {
    openers: FxHashMap<String, Arc<dyn SplitFormatOpener>>,
}

impl FormatRegistry {
    /// Creates an empty [`FormatRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a [`SplitFormatOpener`] for its [`SplitFormatOpener::format`].
    pub fn register(&mut self, opener: Arc<dyn SplitFormatOpener>) {
        self.openers.insert(opener.format().to_owned(), opener);
    }

    /// Returns the registered opener for `format`, if any.
    #[must_use]
    pub fn get(&self, format: &str) -> Option<&dyn SplitFormatOpener> {
        self.openers.get(format).map(Arc::as_ref)
    }

    /// Reconstructs an executable [`Split`] from a [`SplitDescriptor`].
    pub fn reconstruct_split(&self, descriptor: &SplitDescriptor) -> VortexResult<Split> {
        if descriptor.version != SPLIT_WIRE_VERSION {
            vortex_bail!(
                "unsupported SplitDescriptor version {} (expected {})",
                descriptor.version,
                SPLIT_WIRE_VERSION
            );
        }
        let Some(first) = descriptor.objects.first() else {
            vortex_bail!("cannot reconstruct Split from SplitDescriptor with no objects");
        };
        if descriptor.objects.len() > 1 {
            vortex_bail!(
                "multi-object SplitDescriptor ({} objects) reconstruction is not yet supported",
                descriptor.objects.len()
            );
        }
        let Some(opener) = self.get(&first.format) else {
            vortex_bail!("no SplitFormatOpener registered for format {:?}", first.format);
        };
        let plan = opener.open(first, descriptor.root_row_range())?;
        Ok(Split {
            root_row_range: descriptor.root_row_range(),
            estimated_live_rows: descriptor.estimated_live_rows,
            plan,
        })
    }

    /// Reconstructs all [`Split`]s from a [`SplitManifest`].
    pub fn reconstruct_manifest(&self, manifest: &SplitManifest) -> VortexResult<Vec<Split>> {
        if manifest.version != SPLIT_WIRE_VERSION {
            vortex_bail!(
                "unsupported SplitManifest version {} (expected {})",
                manifest.version,
                SPLIT_WIRE_VERSION
            );
        }
        manifest
            .splits
            .iter()
            .map(|desc| self.reconstruct_split(desc))
            .collect()
    }
}

/// Walks `plan` and collects any [`SplitObjectDescriptor`]s exposed by `LazyNode::split_descriptor`.
pub fn collect_object_descriptors(plan: &Plan, out: &mut Vec<SplitObjectDescriptor>) {
    match plan {
        Plan::Lazy(lazy) => {
            if let Some(desc) = lazy.split_descriptor() {
                out.extend(desc.objects);
            }
        }
        Plan::Union { children, .. } => {
            for child in children {
                collect_object_descriptors(child, out);
            }
        }
        Plan::Filter { child, .. }
        | Plan::Project { child, .. }
        | Plan::Delete { child, .. }
        | Plan::Limit { child, .. }
        | Plan::Sort { child, .. }
        | Plan::Offset { child, .. }
        | Plan::Unnest { child, .. } => {
            collect_object_descriptors(child, out);
        }
        Plan::Leaf(_)
        | Plan::AsyncLeaf(_)
        | Plan::Partition(_)
        | Plan::Empty { .. }
        | Plan::Aggregate { .. } => {}
    }
}

#[cfg(all(test, feature = "serde"))]
mod tests {
    use super::*;
    use vortex_array::dtype::{DType, Nullability, PType};

    #[derive(Debug)]
    struct DummyOpener;

    impl SplitFormatOpener for DummyOpener {
        fn format(&self) -> &str {
            "vortex"
        }

        fn open(
            &self,
            _object: &SplitObjectDescriptor,
            _row_range: Range<u64>,
        ) -> VortexResult<Arc<Plan>> {
            Ok(Arc::new(Plan::Empty {
                dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
            }))
        }
    }

    #[test]
    fn split_manifest_json_roundtrip_and_reconstruct() {
        let mut metadata = BTreeMap::new();
        metadata.insert("partition".to_owned(), "p=2026".to_owned());
        let obj = SplitObjectDescriptor {
            format: "vortex".to_owned(),
            uri: "s3://bucket/part-0.vortex".to_owned(),
            size_bytes: Some(4096),
            row_count: Some(1000),
            metadata,
        };
        let desc = SplitDescriptor::new(100..500, 380, vec![obj], vec![]);
        let manifest = SplitManifest::new(vec![desc]);

        let json = manifest.to_json_string().unwrap_or_default();
        assert!(!json.is_empty());

        let decoded = SplitManifest::from_json_str(&json);
        assert!(decoded.is_ok());
        if let Ok(decoded) = decoded {
            assert_eq!(decoded, manifest);

            let mut registry = FormatRegistry::new();
            registry.register(Arc::new(DummyOpener));
            let splits = registry.reconstruct_manifest(&decoded);
            assert!(splits.is_ok());
            if let Ok(splits) = splits {
                assert_eq!(splits.len(), 1);
                assert_eq!(splits[0].root_row_range, 100..500);
                assert_eq!(splits[0].estimated_live_rows, 380);
            }
        }
    }

    #[test]
    fn split_manifest_rejects_unknown_version_and_format() {
        let bad_json = r#"{"version":99,"splits":[]}"#;
        assert!(SplitManifest::from_json_str(bad_json).is_err());

        let obj = SplitObjectDescriptor {
            format: "unknown".to_owned(),
            uri: "file:///tmp/x".to_owned(),
            size_bytes: None,
            row_count: None,
            metadata: BTreeMap::new(),
        };
        let desc = SplitDescriptor::new(0..10, 10, vec![obj], vec![]);
        let registry = FormatRegistry::new();
        assert!(registry.reconstruct_split(&desc).is_err());
    }
}
