//! [`VortexFormat`]: Vortex files for `vortex_table_scan` and `scandal_vortex`.

use std::sync::Arc;

use scandal::io::ObjectId;
use scandal::plan::IoCx;
use scandal::plan::Plan;
use scandal_vortex::DecodedSegmentCache;
use scandal_vortex::VortexLazyTableFile;
use scandal_vortex::VortexSharedState;
use scandal_vortex::open_footer_sans_io;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::file::Footer;
use vortex::file::multi::MultiFileSession;
use vortex::session::SessionExt as _;
use vortex_utils::aliases::dash_map::DashMap;

use super::format::BoundTable;
use super::format::TableFormat;
use super::format::TableQuery;
use super::format::file_spec;
use crate::SESSION;
use crate::native_io::DuckDbIo;

/// Vortex files. Footers are cached per bound table, and in the session's multi-file cache.
pub(crate) struct VortexFormat;

impl TableFormat for VortexFormat {
    fn extension(&self) -> &'static str {
        "vortex"
    }

    fn bind(
        &self,
        first_path: &str,
        _args: Vec<String>,
        io: &DuckDbIo,
    ) -> VortexResult<Arc<dyn BoundTable>> {
        let object = io.register_object(file_spec(first_path));
        let scheduler = Arc::clone(io.scheduler());
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut cx = IoCx::new(&scheduler, &mut session, Some(&scope));
        let (footer, _) = io.block_on(open_footer_sans_io(
            object.id(),
            None,
            None,
            &SESSION,
            &mut cx,
        ))?;
        let footers = DashMap::default();
        let table = VortexTable {
            dtype: footer.dtype().clone(),
            first_file_row_count: footer.row_count(),
            footers: Arc::new(footers),
            decoded_cache: Arc::new(DecodedSegmentCache::new()),
        };
        table.footers.insert(Arc::from(first_path), footer);
        Ok(Arc::new(table))
    }
}

struct VortexTable {
    dtype: DType,
    first_file_row_count: u64,
    /// Footers read by this table's binds and scans, by path.
    footers: Arc<DashMap<Arc<str>, Footer>>,
    /// Shared decoded segment cache across all files in this table.
    decoded_cache: Arc<DecodedSegmentCache>,
}

impl BoundTable for VortexTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn first_file_row_count(&self) -> u64 {
        self.first_file_row_count
    }

    fn lazy_file(
        &self,
        path: &Arc<str>,
        object_id: ObjectId,
        query: &TableQuery<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let cached = self
            .footers
            .get(path)
            .map(|entry| entry.value().clone())
            .or_else(|| {
                SESSION
                    .get_opt::<MultiFileSession>()
                    .and_then(|multi_file| multi_file.get_footer(path.as_ref()))
            });
        let shared_state = Arc::new(
            VortexSharedState::new().with_expected_workers(query.expected_workers.max(1)),
        );
        let mut file = VortexLazyTableFile::new(
            object_id,
            self.dtype.clone(),
            SESSION.clone(),
            Arc::clone(query.plan),
        )
        .with_shared_state(shared_state)
        .with_decoded_cache(Arc::clone(&self.decoded_cache))
        .with_row_filter(query.row_range.clone(), query.selection.clone());
        file = match cached {
            Some(footer) => file.with_cached_footer(footer),
            None => {
                let footers = Arc::clone(&self.footers);
                let key = Arc::clone(path);
                file.with_on_footer(Arc::new(move |footer| {
                    footers.insert(Arc::clone(&key), footer.clone());
                }))
            }
        };
        Ok(Arc::new(Plan::Lazy(Arc::new(file))))
    }
}
