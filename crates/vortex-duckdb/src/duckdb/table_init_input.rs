// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::Debug;
use std::fmt::Formatter;
use std::fmt::Result;

use vortex_utils::parallelism::get_available_parallelism;

use crate::cpp;
use crate::duckdb::TableFilterSet;
use crate::duckdb::TableFilterSetRef;

pub struct TableInitInput<'a> {
    pub input: &'a cpp::duckdb_vx_tfunc_init_input,
}

impl Debug for TableInitInput<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("TableInitInput")
            .field("column_ids", &self.column_ids())
            .field("projection_ids", &self.projection_ids())
            .field("table_filter_set", &self.table_filter_set())
            .finish()
    }
}

impl<'a> TableInitInput<'a> {
    pub fn new(input: &'a cpp::duckdb_vx_tfunc_init_input) -> Self {
        Self { input }
    }

    pub fn column_ids(&self) -> &[u64] {
        unsafe { std::slice::from_raw_parts(self.input.column_ids, self.input.column_ids_count) }
    }

    pub fn projection_ids(&self) -> &[u64] {
        if self.input.projection_ids_count == 0 {
            // from_raw_parts requires a non-null pointer. C++'s empty vector
            // may have a null pointer.
            return &[];
        }
        unsafe {
            std::slice::from_raw_parts(self.input.projection_ids, self.input.projection_ids_count)
        }
    }

    /// The client context of the query the scan runs in.
    pub fn client_context(&self) -> cpp::duckdb_client_context {
        self.input.client_context
    }

    /// Upper-bound DuckDB worker thread count for sizing V3 scan fairness and segment budgets.
    pub fn max_threads(&self) -> usize {
        get_available_parallelism().unwrap_or(1).max(1)
    }

    /// Returns the table filter set for the table function.
    pub fn table_filter_set(&self) -> Option<&TableFilterSetRef> {
        let ptr = self.input.filters;
        if ptr.is_null() {
            None
        } else {
            Some(unsafe { TableFilterSet::borrow(ptr) })
        }
    }
}
