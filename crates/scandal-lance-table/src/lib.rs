//! A read-only Lance snapshot. The host supplies the version listing and resolves
//! object identities. Scandal opens only the selected manifest and schedules the
//! fragment files and deletion vectors independently.

mod deletes;
mod fragment;

use hashbrown::HashSet;
use std::sync::Arc;

use bytes::Buf;
use lance_core::cache::LanceCache;
use lance_table::feature_flags::ensure_can_read_manifest;
use lance_table::format::{MAGIC, Manifest, pb};
use lance_table::io::commit::ManifestNamingScheme;
use prost::Message;
use scandal::format::FooterLayout;
use scandal::io::{ByteRead, ObjectId, ObjectSpec, ReadTarget};
use scandal::plan::{IoContext, Plan};
use scandal_lance_file::{DEFAULT_LANCE_CACHE_BYTES, schema_dtype};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::fragment::FragmentNode;

#[derive(Debug)]
pub struct LanceTable {
    version: u64,
    plan: Arc<Plan>,
}

impl LanceTable {
    /// Select from a host listing of the immediate children of `_versions/`.
    /// Detached and staged manifests never participate in latest-version selection.
    pub fn select_manifest<'a>(
        paths: impl IntoIterator<Item = &'a str>,
        version: Option<u64>,
    ) -> VortexResult<&'a str> {
        paths
            .into_iter()
            .filter_map(|path| {
                let v = manifest_version(path)?;
                version
                    .is_none_or(|wanted| wanted == v)
                    .then_some((v, path))
            })
            .max()
            .map(|(_, path)| path)
            .ok_or_else(|| vortex_err!("no committed Lance manifest for version {version:?}"))
    }

    /// Open a pinned manifest. The resolver maps a dataset-relative path and
    /// optional manifest size to a host descriptor without performing I/O.
    pub async fn open(
        manifest: &ObjectSpec,
        resolve: impl Fn(&str, Option<u64>) -> VortexResult<ObjectSpec>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let snapshot = read_manifest(manifest, io).await?;
        if let Some(version) = manifest_version(&manifest.identity.location) {
            vortex_ensure!(
                version == snapshot.version,
                "Lance manifest version mismatch"
            );
        }
        ensure_can_read_manifest(&snapshot).map_err(|e| vortex_err!("Lance snapshot: {e}"))?;
        let dtype = schema_dtype(&snapshot.schema)?;
        let schema = Arc::new(snapshot.schema);
        let cache = Arc::new(LanceCache::with_capacity(DEFAULT_LANCE_CACHE_BYTES));
        let parts = snapshot
            .fragments
            .iter()
            .map(|fragment| FragmentNode::plan(fragment, &schema, &dtype, &cache, &resolve))
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(Self {
            version: snapshot.version,
            plan: Plan::try_from_partitions(dtype, parts)?,
        })
    }

    pub fn version(&self) -> u64 {
        self.version
    }
    pub fn plan(&self) -> Arc<Plan> {
        Arc::clone(&self.plan)
    }
}

fn manifest_version(path: &str) -> Option<u64> {
    let name = path.rsplit('/').next()?;
    let number = name.strip_suffix(".manifest")?;
    if !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    ManifestNamingScheme::detect_scheme(name)?.parse_version(name)
}

// Only the length-delimited message immediately before the trailer is
// required. Earlier buffers can hold large optional index inventories.
async fn read_manifest(spec: &ObjectSpec, io: &mut IoContext<'_>) -> VortexResult<Manifest> {
    let id = io.bind_object(spec)?;
    let tail = io
        .read_footer_tail(
            id,
            FooterLayout::Transfer { minimum: 20 },
            spec.object_len_bytes,
            None,
        )
        .await?;
    vortex_ensure!(
        tail.len() >= 20 && tail.ends_with(MAGIC),
        "invalid Lance manifest trailer"
    );
    let end = io
        .scheduler()
        .object_len(id)
        .ok_or_else(|| vortex_err!("unknown Lance manifest length"))?;
    let offset = (&tail[tail.len() - 16..]).get_u64_le();
    let length = end
        .checked_sub(offset)
        .filter(|n| *n >= 20 && *n <= u64::from(u32::MAX) + 20)
        .ok_or_else(|| vortex_err!("invalid Lance manifest offset"))?;
    let prefix = read_prefix(io, id, offset, length, tail.len()).await?;
    io.compute(move |_| {
        let suffix = &tail[tail.len().saturating_sub(usize::try_from(length)?)..tail.len() - 16];
        let mut bytes = prefix.as_deref().unwrap_or_default().chain(suffix);
        vortex_ensure!(
            bytes.remaining() >= 4 && bytes.get_u32_le() as usize == bytes.remaining(),
            "invalid Lance manifest length"
        );
        let proto =
            pb::Manifest::decode(bytes).map_err(|e| vortex_err!("Lance manifest protobuf: {e}"))?;
        checked_manifest(proto)
    })
    .await
}

// The Lance conversion builds cumulative live offsets by subtracting the
// deletion count from each fragment extent. Check both arithmetic operations
// before handing malformed metadata to that conversion.
fn checked_manifest(proto: pb::Manifest) -> VortexResult<Manifest> {
    let mut extent = 0_usize;
    let mut ids = HashSet::with_capacity(proto.fragments.len());
    for fragment in &proto.fragments {
        vortex_ensure!(
            ids.insert(fragment.id),
            "duplicate Lance fragment {}",
            fragment.id
        );
        let deleted = fragment
            .deletion_file
            .as_ref()
            .map_or(0, |d| d.num_deleted_rows);
        vortex_ensure!(
            deleted <= fragment.physical_rows,
            "invalid Lance deletion count"
        );
        extent = extent
            .checked_add(usize::try_from(fragment.physical_rows)?)
            .ok_or_else(|| vortex_err!("Lance row count overflow"))?;
    }
    Manifest::try_from(proto).map_err(|e| vortex_err!("Lance manifest: {e}"))
}

// A suffix probe establishes object length. Retain those bytes and request
// just the uncovered prefix of the message, even for large deletion files.
async fn read_prefix(
    io: &mut IoContext<'_>,
    id: ObjectId,
    offset: u64,
    length: u64,
    tail: usize,
) -> VortexResult<Option<ByteBuffer>> {
    let missing = length.saturating_sub(tail as u64);
    if missing == 0 {
        return Ok(None);
    }
    let target = ReadTarget::new(id, ByteRead::range(offset, u32::try_from(missing)?));
    let buffers = io.fetch([target]).await?;
    let prefix = buffers
        .get_index(0)
        .and_then(|b| b.as_host_opt())
        .filter(|bytes| bytes.len() as u64 == missing)
        .ok_or_else(|| vortex_err!("missing Lance metadata bytes"))?;
    Ok(Some(prefix.clone()))
}

fn validate_path(path: &str) -> VortexResult<()> {
    vortex_ensure!(
        !path.contains('\\') && path.split('/').all(|part| !matches!(part, "" | "." | "..")),
        "invalid Lance relative path {path}"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
