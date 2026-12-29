// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use crate::cpp;
use vortex::error::{VortexResult, vortex_err};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Query {
    pub(super) connection: u64,
    pub(super) active: u64,
}

impl Query {
    pub(super) fn current(context: cpp::duckdb_client_context) -> Option<Self> {
        let mut query = Self {
            connection: 0,
            active: 0,
        };
        // SAFETY: bind and global init receive the current live context.
        unsafe {
            cpp::duckdb_vx_active_query(context, &raw mut query.connection, &raw mut query.active)
        }
        .then_some(query)
    }

    /// What tells this query from every other that runs now.
    pub(super) fn validate(self, context: cpp::duckdb_client_context) -> VortexResult<()> {
        if Some(self) != Self::current(context) {
            return Err(vortex_err!("file statistics require a fresh query binding"));
        }
        Ok(())
    }
}
