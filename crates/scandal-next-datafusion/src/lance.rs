//! Only the manifest is read at bind. Data objects are immutable within the dataset.
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::datasource::listing::ListingTableUrl;
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use scandal_datafusion::default_scandal_session;
use scandal_next::values::Store;
use scandal_next_lance_table::open;

use crate::files::{Files, Location};
use crate::{Formats, NextTable, defaults, to_df};

impl NextTable {
    /// Pin a committed Lance version, defaulting to the latest.
    pub async fn lance(state: &dyn Session, path: &str, version: Option<u64>) -> Result<Self> {
        Self::lance_with_formats(state, path, version, defaults()).await
    }

    pub async fn lance_with_formats(
        state: &dyn Session,
        path: &str,
        version: Option<u64>,
        formats: Formats,
    ) -> Result<Self> {
        let root = path.trim_end_matches('/');
        let dir = ListingTableUrl::parse(format!("{root}/_versions/"))?;
        let store = state.runtime_env().object_store(dir.object_store())?;
        let mut listing = store.list(Some(dir.prefix()));
        let mut paths = vec![];
        while let Some(meta) = listing.try_next().await? {
            if let Some(name) = meta.location.filename()
                && meta.location.parent().as_ref() == Some(dir.prefix())
            {
                paths.push(format!("{root}/_versions/{name}"));
            }
        }
        let (version, path) = open::select(paths.into_iter(), version).map_err(to_df)?;
        let session = default_scandal_session();
        let limit = crate::host::memory_limit(state.runtime_env().memory_pool.memory_limit());
        let cache = Store::with_workers(limit, state.config().target_partitions());
        let files = Files::new(
            vec![Location::parse(state, &path)?],
            Arc::clone(&cache),
            None,
            formats.clone(),
        )
        .map_err(to_df)?;
        let manifest = files
            .whole(&session, |size| open::manifest(size, version))
            .await
            .map_err(to_df)?;
        let mut snapshot = open::Snapshot::new(&path, &manifest, formats.clone()).map_err(to_df)?;
        let mut places = Vec::new();
        for (name, len) in &mut snapshot.files {
            let place = Location::parse(state, name)?;
            if len.is_none() {
                *len = Some(match &place {
                    Location::Path(path) => std::fs::metadata(path)?.len(),
                    Location::Object(store, url) => store.head(url.prefix()).await?.size,
                });
            }
            places.push(place);
        }
        let files = Files::snapshot(places, cache, formats);
        let rows = snapshot.rows.and_then(|n| usize::try_from(n).ok());
        let plan = snapshot
            .plan(&files.0.pinned, &session, files.2.estimate())
            .map_err(to_df)?;
        Self::from_plan(files, plan, session, None, rows)
    }
}
