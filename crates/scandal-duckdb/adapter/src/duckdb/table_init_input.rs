// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::Debug;
use std::fmt::Formatter;
use std::fmt::Result;

use crate::cpp;
use crate::duckdb::TableFilterSet;
use crate::duckdb::TableFilterSetRef;
use crate::table_function::BindState;

pub struct TableInitInput<'a> {
    input: &'a cpp::duckdb_vx_tfunc_init_input,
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
    /// Borrow a DuckDB table function initialization callback's arguments.
    ///
    /// # Safety
    /// For the entire borrow, bind_data must point to an immutable BindState,
    /// nonempty ID arrays must be valid immutable slices of their stated lengths,
    /// and any non-null filter set must remain valid and immutable. The client
    /// context must remain valid through execution, including asynchronous reads.
    pub unsafe fn new(input: &'a cpp::duckdb_vx_tfunc_init_input) -> Self {
        Self { input }
    }

    pub fn bind_data(&self) -> &BindState {
        unsafe { &*self.input.bind_data.cast::<BindState>() }
    }

    pub fn column_ids(&self) -> &[u64] {
        if self.input.column_ids_count == 0 {
            return &[];
        }
        unsafe { std::slice::from_raw_parts(self.input.column_ids, self.input.column_ids_count) }
    }

    pub fn extracts(&self) -> &[[u64; 2]] {
        if self.input.extracts_len == 0 {
            return &[];
        }
        // The C++ init callback keeps these pairs alive with the column IDs.
        unsafe {
            std::slice::from_raw_parts(self.input.extracts.cast(), self.input.extracts_len / 2)
        }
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
        self.input.max_threads.max(1)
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
