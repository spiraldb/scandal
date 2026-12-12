//! A file answers in its physical schema. Map the inputs the format can
//! understand before asking for any pruning, then expose table-typed rows.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_err};

use super::{OpenPredicates, ScanRequest};
use crate::compile::QueryMasks;
use crate::plan::{
    ColMask, Field, FieldId, FieldMask, FileProjection, IoCx, LazyNode, Plan, ScanQuery,
};

impl ScanRequest {
    /// Expand an opened file as rows of the declared table. This is the
    /// boundary for directories and table formats with per-file schemas.
    /// A rejected schema cannot supply even a metadata-only answer.
    pub async fn expand_table_file(
        &self,
        table: &DType,
        file: &Arc<dyn LazyNode>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let Some(projection) = FileProjection::try_new(table, file.dtype())? else {
            if self.folds_from(file.as_ref()) {
                return Ok(Arc::new(Plan::Lazy(Arc::clone(file))));
            }
            return file.expand(self, io).await;
        };
        self.expand_projected_file(table, file, &projection, io)
            .await
    }

    /// Schema resolution is independent of the generation that supplies
    /// predicates, row restrictions and file-relative deletes.
    pub(in crate::format) async fn expand_projected_file(
        &self,
        table: &DType,
        file: &Arc<dyn LazyNode>,
        projection: &Arc<FileProjection>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let request = self.physical_request(table, file.dtype(), projection)?;
        let plan = file.expand(&request, io).await?;
        projection.apply_file(&plan, &request, io).await
    }

    /// The columns this region needs, resolved against the file. Table
    /// ordinals may be unrelated to the column order in a particular footer.
    #[must_use]
    pub fn physical_columns(&self) -> ColMask {
        match &self.region {
            Some(view) if view.output().is_none() => {
                QueryMasks::masks_to_col_mask(view.field_masks(), self.table_dtype.as_ref())
            }
            _ => self.blueprint.masks().total_cols.clone(),
        }
    }

    fn physical_request(
        &self,
        table: &DType,
        file: &DType,
        projection: &FileProjection,
    ) -> VortexResult<Self> {
        let query = self.query_for(table);
        let mut masks = query.field_masks().to_vec();
        if let DType::Struct(fields, _) = file {
            masks.retain(|mask| match mask {
                FieldMask::All => true,
                FieldMask::Exact(path) | FieldMask::Prefix(path) => match path.parts().first() {
                    Some(Field::Name(name)) => fields.find(name).is_some(),
                    _ => true,
                },
            });
        }
        let mut child = self.clone().with_materialized_fields();
        let ids = |columns: &mut Vec<FieldId>| {
            *columns = columns
                .iter()
                .filter_map(|&id| projection.physical_column(id))
                .collect();
        };
        let needs = &mut child.spec.needs;
        ids(&mut needs.dynamic_zone_cols);
        ids(&mut needs.finest_zones);
        ids(&mut child.spec.tuning.dict_cols);
        if let Some(order) = &mut needs.ordered {
            if let Some(id) = projection.physical_column(order.column) {
                order.column = id;
            } else if table
                .as_struct_fields_opt()
                .is_some_and(|fields| order.column.0 < fields.nfields())
            {
                // A synthesized NULL column is already sorted in any direction.
                needs.ordered = None;
            } else {
                return Err(vortex_err!("ordered column is outside the table schema"));
            }
        }
        child.spec.tuning.zone_order = child.spec.tuning.zone_order.and_then(|mut hint| {
            hint.column = projection.physical_column(hint.column)?;
            Some(hint)
        });
        // A sorted probe uses zones before opening their data. Keep
        // the same coordinate system across both steps.
        child.spec.preserve_positions =
            !self.allows_open_pruning() || !needs.finest_zones.is_empty();
        // The parent still owns the residuals, active row domain and output.
        // Keep file-relative deletes attached until the format consumes them.
        let predicates = OpenPredicates::for_file(self, file);
        let filters = predicates.all.iter().map(|c| c.eval.clone()).collect();
        child.region = Some(Arc::new(
            ScanQuery::from_field_masks(masks)
                .with_filters(filters)
                .with_has_opaque_filters(true)
                .with_compaction_allowed(
                    query.compaction_allowed() && !child.spec.preserve_positions,
                ),
        ));
        child.open = Some(Arc::new(predicates));
        child.spec.table_dtype = Some(file.clone());
        child.spec.opaque = true;
        Ok(child)
    }
}
