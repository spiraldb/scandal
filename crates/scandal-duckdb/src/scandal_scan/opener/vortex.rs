//! [`VortexOpener`]: `.vortex` files for `scandal_vortex`.

use std::sync::{Arc, LazyLock};

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::compile::Blueprint;
use scandal::io::{IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity};
use scandal::plan::{IoCx, Plan};
use scandal_vortex::VortexPlanBuilder;
use vortex_error::VortexResult;

use super::{FileStatKey, OpenedTable, TableBacking, TableOpener, drive_sans_io_sync};
use crate::scandal_scan::runtime::{shared_runtime, shared_session};

/// Plans of opened Vortex files, reused while a file's length and modification time hold.
static PLANS: LazyLock<RwLock<FxHashMap<FileStatKey, Arc<CachedVortexFile>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

struct CachedVortexFile {
    backing: TableBacking,
    table: Arc<Plan>,
    identity: ObjectIdentity,
    object_id: ObjectId,
}

/// Opens a local or `http://` Vortex file, pruned to its footer's layout.
pub struct VortexOpener;

impl TableOpener for VortexOpener {
    fn open(path: &str, _args: &[String]) -> VortexResult<OpenedTable> {
        let (backing, file_len, modified) = TableBacking::open(path)?;
        let key = FileStatKey {
            path: path.to_owned(),
            file_len,
            modified,
        };
        if let Some(cached) = PLANS.read().get(&key) {
            return Ok(OpenedTable {
                plan: Arc::clone(&cached.table),
                backing: cached.backing.clone(),
                file_len,
                identity: cached.identity.clone(),
                object_id: cached.object_id,
            });
        }

        let identity = key.object_identity();
        let object_id = backing.register(identity.clone(), file_len);
        let scheduler = Arc::clone(shared_runtime().scheduler());
        let scope = scheduler.scope();
        let mut io_session = scheduler.session(&scope);
        let mut io_cx = IoCx::new(&scheduler, &mut io_session, Some(&scope));
        let builder = VortexPlanBuilder::new(shared_session().clone(), object_id);
        let (_footer, plan) = drive_sans_io_sync(
            &scheduler,
            builder.open_pruned_sans_io(Some(file_len), &[], &mut io_cx),
        )?;
        PLANS.write().insert(
            key,
            Arc::new(CachedVortexFile {
                backing: backing.clone(),
                table: Arc::clone(&plan),
                identity: identity.clone(),
                object_id,
            }),
        );
        Ok(OpenedTable {
            plan,
            backing,
            file_len,
            identity,
            object_id,
        })
    }

    /// Vortex knows its segment layout, so it announces exactly the projected segments, and
    /// prefetches them for unfiltered scans.
    fn stage_remote_reads(
        plan: &Plan,
        blueprint: &Blueprint,
        scheduler: &Arc<IoScheduler>,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        let cols = &blueprint.masks.total_cols;
        if cols.is_empty() {
            return Ok(0);
        }
        // Announcing is advisory: a failure only forgoes read-ahead.
        if let Err(err) =
            VortexPlanBuilder::announce_plan_reads(plan, cols, scheduler, session, scope)
        {
            tracing::debug!(%err, "announce_plan_reads failed");
        }
        if !blueprint.conjuncts.is_empty() {
            return Ok(0);
        }
        Ok(
            VortexPlanBuilder::prefetch_plan_reads(plan, cols, scheduler, session, scope)
                .unwrap_or(0),
        )
    }
}
