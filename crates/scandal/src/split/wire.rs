//! Versioned, format-agnostic serializable split descriptors for distributed execution.

use crate::io::ObjectSpec;
use crate::plan::Plan;
use crate::split::Split;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use std::ops::Range;
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_err};

/// Current wire format version for [`SplitDescriptor`] and [`SplitManifest`].
pub const SPLIT_WIRE_VERSION: u32 = 1;

/// Serializable reference to an object/file backing a split or delete file.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitObjectDescriptor {
    /// Object location / URI.
    pub location: String,
    /// Optional ETag or version token for cache/snapshot validation.
    pub version_token: Option<String>,
    /// Total byte length of the object.
    pub byte_len: u64,
}

impl SplitObjectDescriptor {
    /// Converts this descriptor into an [`ObjectSpec`].
    #[must_use]
    pub fn to_object_spec(&self) -> ObjectSpec {
        let spec = ObjectSpec::new(self.location.clone(), self.byte_len);
        match &self.version_token {
            Some(etag) => spec.with_etag(etag.clone()),
            None => spec,
        }
    }
}

impl From<&ObjectSpec> for SplitObjectDescriptor {
    fn from(spec: &ObjectSpec) -> Self {
        Self {
            location: spec.uri().to_owned(),
            version_token: spec.etag().map(str::to_owned),
            byte_len: spec.len(),
        }
    }
}

/// Serializable reference to a positional delete file or Puffin deletion vector blob.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitDeleteDescriptor {
    /// Delete format identifier (e.g. `"positional"`, `"puffin_dv"`).
    pub format: String,
    /// Backing object for the delete data.
    pub object: SplitObjectDescriptor,
    /// Optional byte offset within `object` (for Puffin DV blobs).
    pub offset: Option<u64>,
    /// Optional byte length within `object` (for Puffin DV blobs).
    pub len: Option<u64>,
}

/// Versioned, format-agnostic descriptor for a single distributed [`Split`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitDescriptor {
    /// Wire format version (`SPLIT_WIRE_VERSION`).
    pub version: u32,
    /// Format identifier (e.g. `"parquet"`, `"vortex"`, `"duckdb"`).
    pub format: String,
    /// Backing data object.
    pub object: SplitObjectDescriptor,
    /// Physical row window `[start..end)` within the file/object.
    pub row_range: Range<u64>,
    /// Optional pruned row-group / zone ordinals.
    pub selected_row_groups: Option<Vec<usize>>,
    /// Optional positional delete / Puffin DV blob references.
    pub deletes: Vec<SplitDeleteDescriptor>,
    /// Partition column values or lightweight metadata pairs.
    pub partition_values: Vec<(String, String)>,
}

impl SplitDescriptor {
    /// Creates a new [`SplitDescriptor`] at [`SPLIT_WIRE_VERSION`].
    #[must_use]
    pub fn new(
        format: impl Into<String>,
        object: SplitObjectDescriptor,
        row_range: Range<u64>,
    ) -> Self {
        Self {
            version: SPLIT_WIRE_VERSION,
            format: format.into(),
            object,
            row_range,
            selected_row_groups: None,
            deletes: Vec::new(),
            partition_values: Vec::new(),
        }
    }

    /// Serializes this descriptor to a JSON string.
    #[cfg(feature = "serde")]
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Serializes this descriptor to UTF-8 JSON bytes.
    #[cfg(feature = "serde")]
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// Deserializes a [`SplitDescriptor`] from a JSON string.
    #[cfg(feature = "serde")]
    pub fn from_json(s: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(s)
    }

    /// Deserializes a [`SplitDescriptor`] from UTF-8 JSON bytes.
    #[cfg(feature = "serde")]
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

/// Versioned collection of [`SplitDescriptor`]s produced by a coordinator.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SplitManifest {
    /// Wire format version (`SPLIT_WIRE_VERSION`).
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

    /// Builds a [`SplitManifest`] from a slice of [`Split`]s if every split
    /// can be lowered to a [`SplitDescriptor`].
    #[must_use]
    pub fn from_splits(splits: &[Split]) -> Option<Self> {
        let descriptors = splits
            .iter()
            .map(Split::descriptor)
            .collect::<Option<Vec<_>>>()?;
        Some(Self::new(descriptors))
    }

    /// Serializes this manifest to a JSON string.
    #[cfg(feature = "serde")]
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Serializes this manifest to UTF-8 JSON bytes.
    #[cfg(feature = "serde")]
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// Deserializes a [`SplitManifest`] from a JSON string.
    #[cfg(feature = "serde")]
    pub fn from_json(s: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(s)
    }

    /// Deserializes a [`SplitManifest`] from UTF-8 JSON bytes.
    #[cfg(feature = "serde")]
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

impl Split {
    /// Extracts a serializable [`SplitDescriptor`] from this split's underlying plan, if supported.
    #[must_use]
    pub fn descriptor(&self) -> Option<SplitDescriptor> {
        let mut desc = extract_plan_descriptor(&self.plan)?;
        desc.row_range = self.root_row_range.clone();
        Some(desc)
    }
}

fn extract_plan_descriptor(plan: &Plan) -> Option<SplitDescriptor> {
    match plan {
        Plan::Lazy(lazy) => lazy.split_descriptor(),
        Plan::Slice { input, .. }
        | Plan::Filter { input, .. }
        | Plan::Project { input, .. }
        | Plan::Take { input, .. }
        | Plan::Delete { input, .. } => extract_plan_descriptor(input),
        _ => None,
    }
}

/// Format-specific opener that reconstructs an executable [`Plan`] from a [`SplitDescriptor`].
pub trait SplitFormatOpener: Send + Sync {
    /// Format name handled by this opener (e.g. `"parquet"`, `"vortex"`).
    fn format(&self) -> &str;

    /// Reconstructs an executable [`Plan`] for `desc` on a remote worker.
    fn open_split<'a>(&'a self, desc: &'a SplitDescriptor) -> BoxFuture<'a, VortexResult<Arc<Plan>>>;
}

/// Registry mapping format identifiers to [`SplitFormatOpener`] implementations.
#[derive(Default)]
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

    /// Reconstructs an executable [`Plan`] from `desc` using the registered opener for `desc.format`.
    pub fn open_split_descriptor<'a>(
        &'a self,
        desc: &'a SplitDescriptor,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if desc.version != SPLIT_WIRE_VERSION {
            let version = desc.version;
            return Box::pin(async move {
                Err(vortex_err!(
                    "unsupported split descriptor version {version} (expected {SPLIT_WIRE_VERSION})"
                ))
            });
        }
        let Some(opener) = self.openers.get(&desc.format) else {
            let format = desc.format.clone();
            return Box::pin(async move {
                Err(vortex_err!(
                    "no SplitFormatOpener registered for format '{format}'"
                ))
            });
        };
        let opener = Arc::clone(opener);
        Box::pin(async move { opener.open_split(desc).await })
    }
}
