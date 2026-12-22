//! `VortexLayoutLowerer` for Vortex `IndexedLayout` (`vortex.indexed`).

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::{LayoutId, LayoutRef};

use scandal::plan::Plan;

use crate::registry::{VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `IndexedLayout` (`vortex.indexed`), forwarding to its data child.
#[derive(Debug, Default)]
pub struct IndexedLowerer;

impl VortexLayoutLowerer for IndexedLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::indexed()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
            vortex_bail!("IndexedLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}
