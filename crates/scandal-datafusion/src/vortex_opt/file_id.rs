// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Synthetic physical expression representing per-file `u32` ordinals in late-materialized Top-K.

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use arrow_schema::Schema;
use datafusion_common::Result as DFResult;
use datafusion_common::exec_err;
use datafusion_expr::ColumnarValue;
use datafusion_physical_expr::PhysicalExpr;

/// Returns the non-null `UInt32` file ordinal assigned by a late-materialized Top-K scan.
///
/// Replaced per file by `ScandalVortexOpener` with a constant `UInt32` literal before scan
/// compilation.
pub(crate) fn file_id_expr() -> Arc<dyn PhysicalExpr> {
    Arc::new(FileIdExpr)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FileIdExpr;

impl fmt::Display for FileIdExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("file_id()")
    }
}

impl PhysicalExpr for FileIdExpr {
    fn data_type(&self, _input_schema: &Schema) -> DFResult<DataType> {
        Ok(DataType::UInt32)
    }

    fn nullable(&self, _input_schema: &Schema) -> DFResult<bool> {
        Ok(false)
    }

    fn evaluate(&self, _batch: &RecordBatch) -> DFResult<ColumnarValue> {
        exec_err!("file_id() must be evaluated by a Vortex scan")
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> DFResult<Arc<dyn PhysicalExpr>> {
        if !children.is_empty() {
            return exec_err!("file_id() has no children");
        }
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }

    fn is_volatile_node(&self) -> bool {
        true
    }
}
