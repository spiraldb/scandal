use crate::to_df;
use datafusion::common::Result as DFResult;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use scandal::plan::{Emit, UnnestNullHandling, UnnestSpec};
use vortex_array::dtype::DType;
use vortex_array::dtype::FieldPath;
use vortex_expr::{Expression, and_collect};
#[derive(Clone, Debug)]
pub struct UnnestEmit {
    pub(crate) list_path: FieldPath,
    pub(crate) zip_paths: Vec<FieldPath>,
    pub(crate) null_handling: UnnestNullHandling,
    pub(crate) element_filter_exprs: Vec<Expression>,
    pub(crate) post_filter_exprs: Vec<Expression>,
    pub(crate) scan_projection: Expression,
    pub(crate) output_fields: Vec<FieldPath>,
    pub(crate) output_col_to_parent_table_expr: Vec<Option<PhysicalExprRef>>,
}

impl UnnestEmit {
    /// Plain parent table column ordinal for `output_slot`, if that output slot projects one.
    #[must_use]
    pub fn parent_table_column(&self, output_slot: usize) -> Option<usize> {
        self.output_col_to_parent_table_expr
            .get(output_slot)?
            .as_ref()?
            .downcast_ref::<Column>()
            .map(Column::index)
    }

    /// Bind element and post filters in their respective domains.
    pub fn bind(&self, dtype: &DType) -> DFResult<Emit> {
        let elem_dtype = UnnestSpec::elem_dtype(dtype, &self.list_path).map_err(to_df)?;
        let file_null_handling = if self.zip_paths.is_empty() {
            UnnestSpec::effective_null_handling(dtype, &self.list_path, self.null_handling)
                .map_err(to_df)?
        } else {
            self.null_handling
        };
        let virtual_row_dtype = UnnestSpec::virtual_row_dtype_zipped(
            dtype,
            &self.list_path,
            &self.zip_paths,
            file_null_handling,
        )
        .map_err(to_df)?;

        let bound_elem_filter = and_collect(self.element_filter_exprs.iter().cloned())
            .map(|f| f.bind(&elem_dtype)?.optimize_recursive())
            .transpose()
            .map_err(to_df)?;
        let bound_post_filter = and_collect(self.post_filter_exprs.iter().cloned())
            .map(|f| f.bind(&virtual_row_dtype)?.optimize_recursive())
            .transpose()
            .map_err(to_df)?;
        let bound_projection = self
            .scan_projection
            .bind(&virtual_row_dtype)
            .and_then(|b| b.optimize_recursive())
            .map_err(to_df)?;

        let spec = UnnestSpec::new(self.list_path.clone(), bound_projection)
            .with_output_fields(self.output_fields.clone())
            .with_zip_paths(self.zip_paths.clone())
            .with_null_handling(file_null_handling)
            .with_element_filter(bound_elem_filter)
            .with_post_filter(bound_post_filter);

        Ok(Emit::unnest(spec))
    }
}
