//! A file answers in its physical schema. Map the inputs the format can
//! understand before asking for any pruning, then expose table-typed rows.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_err};

use super::{ExpansionRequest, OpenPredicates};
use crate::compile::ScanMasks;
use crate::format::SubtreeDemand;
use crate::plan::{
    BoundFieldExt, ColumnSelection, FieldOrdinal, IoContext, LazyNode, OrderingMapping, Plan,
    SchemaProjection, ValueBound,
};

impl ExpansionRequest {
    /// Resolve the live ranking key against the schema that owns the statistics.
    /// A single zone can still reject the file when a later cutoff tightens.
    #[must_use]
    pub fn ranking_bound(&self, dtype: &DType) -> Option<(FieldOrdinal, ValueBound)> {
        let column = self.ranking_column()?;
        let bound =
            ValueBound::top_field(dtype, column, self.hints().zone_order?.descending).ok()?;
        (bound.input.physical_field(dtype) == Some(column)).then_some((column, bound))
    }

    /// Keep a whole-file source for ordering or resident statistics. When
    /// positions must survive expansion, the enclosing consumer can still
    /// reject the file before reading deletes. This never requests a read.
    #[must_use]
    pub fn needs_file_evidence(&self, demand: &SubtreeDemand, has_statistics: bool) -> bool {
        let ordered = self.requirements().ordered.is_some() || self.ranking_column().is_some();
        (has_statistics && !demand.aggregates().is_empty())
            || (ordered && self.static_conjuncts().next().is_none())
            || (!self.allows_open_pruning()
                && (ordered || (has_statistics && demand.needs_evidence())))
    }

    pub(crate) fn validate_delete_support(&self, file: &dyn LazyNode) -> VortexResult<()> {
        if self.deletes().is_some() && !file.accepts_root_deletes() {
            return Err(vortex_err!(
                "file-relative deletes require an unexpanded file root"
            ));
        }
        Ok(())
    }

    /// Validate every nonempty lazy replacement before its caller can interpret
    /// positions or masks in the declared schema.
    pub(crate) async fn expand_checked(
        &self,
        node: &dyn LazyNode,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let plan = node.expand(self, io).await?;
        if !plan.is_proven_empty() && !self.accepts_expansion(node.dtype(), plan.dtype()) {
            return Err(vortex_err!(
                "expanded root changed its declared type from {} to {}",
                node.dtype(),
                plan.dtype()
            ));
        }
        Ok(plan)
    }

    /// An expansion preserves its declared schema, including the ordinals of
    /// omitted fields. Outside schema remapping, a format may replace
    /// an undemanded column with Null. Schema remapping validates all physical
    /// fields before applying casts or translating evidence.
    #[must_use]
    pub fn accepts_expansion(&self, declared: &DType, expanded: &DType) -> bool {
        if expanded == declared {
            return true;
        }
        if self.requires_exact_schema() {
            return false;
        }
        let (DType::Struct(input, nulls), DType::Struct(output, actual)) = (declared, expanded)
        else {
            return false;
        };
        if actual != nulls || input.names() != output.names() {
            return false;
        }
        let columns = self.physical_columns();
        input
            .fields()
            .zip(output.fields())
            .enumerate()
            .all(|(i, (before, after))| {
                before == after
                    || (matches!(after, DType::Null)
                        && !columns.contains_field(FieldOrdinal(i), declared))
            })
    }

    /// Expand an opened file as rows of the declared table. This is the
    /// boundary for directories and table formats with per-file schemas.
    /// A rejected schema cannot supply even a metadata-only answer.
    pub async fn expand_table_file(
        &self,
        table: &DType,
        file: &Arc<dyn LazyNode>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        self.validate_delete_support(file.as_ref())?;
        let Some(projection) = SchemaProjection::try_new(table, file.dtype())? else {
            if self.can_answer_from_metadata(file.as_ref()) {
                return Ok(Arc::new(Plan::Lazy(Arc::clone(file))));
            }
            return self.expand_checked(file.as_ref(), io).await;
        };
        self.expand_projected_file(file, &projection, io).await
    }

    /// Schema resolution is independent of the generation that supplies
    /// predicates, row restrictions and file-relative deletes.
    pub(crate) async fn expand_projected_file(
        &self,
        file: &Arc<dyn LazyNode>,
        projection: &Arc<SchemaProjection>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let request = self.physical_request(projection.table_dtype(), file.dtype(), projection)?;
        let plan = file.expand(&request, io).await?;
        projection.apply(&plan)
    }

    /// The columns this subtree needs, resolved against the file. Table
    /// ordinals may be unrelated to the column order in a particular footer.
    #[must_use]
    pub fn physical_columns(&self) -> ColumnSelection {
        match &self.demand {
            Some(demand) => ScanMasks::masks_to_column_selection(
                demand.field_masks(),
                self.request.table_dtype.as_ref(),
            ),
            _ => self.request.program.masks().total_cols.clone(),
        }
    }

    fn physical_request(
        &self,
        table: &DType,
        file: &DType,
        projection: &SchemaProjection,
    ) -> VortexResult<Self> {
        let demand = self.demand_for(table);
        let mut child = self.clone();
        child.require_exact_schema = true;
        if self.requires_field_sources() {
            child.require_field_sources = true;
        }
        let requirements = &mut child.request.requirements;
        requirements.dynamic_zone_cols = requirements
            .dynamic_zone_cols
            .iter()
            .filter_map(|&id| projection.field_mapping(id)?.stats_column())
            .collect();
        child.request.hints.dict_cols = child
            .request
            .hints
            .dict_cols
            .iter()
            .filter_map(|&id| projection.field_mapping(id)?.dict_column())
            .collect();
        if let Some(order) = &mut requirements.ordered {
            let Some(resolved) = projection.field_mapping(order.column) else {
                return Err(vortex_err!("ordered column is outside the table schema"));
            };
            match resolved.ordering() {
                OrderingMapping::Physical(phys_id) => {
                    order.column = phys_id;
                }
                OrderingMapping::Constant => {
                    // A constant column is already sorted in any direction.
                    requirements.ordered = None;
                }
                OrderingMapping::AscendingRowId if !order.descending => {
                    // A synthesized row-ID column is strictly ascending in file order.
                    requirements.ordered = None;
                }
                OrderingMapping::AscendingRowId => {
                    return Err(vortex_err!(
                        "cannot guarantee descending order on synthesized ascending row-ID column {:?}",
                        order.column
                    ));
                }
                OrderingMapping::Unordered => {
                    return Err(vortex_err!(
                        "cannot guarantee ordering on coalesced file-default column {:?}",
                        order.column
                    ));
                }
            }
        }
        child.request.hints.zone_order = child.request.hints.zone_order.and_then(|mut hint| {
            hint.column = projection.field_mapping(hint.column)?.stats_column()?;
            Some(hint)
        });
        // A sorted probe uses zones before opening their data. Keep
        // the same coordinate system across both steps. Preserve translated
        // predicates even when positions cannot be compacted so deferred
        // format expansion (e.g. Parquet `PendingPages`) still fetches
        // column page indexes for runtime zone pruning.
        let preserve_positions = !self.allows_open_pruning();
        // The parent still owns the residuals, active row domain and output.
        // Keep file-relative deletes attached until the format consumes them.
        let mut inputs = projection.input_demand(&demand, true);
        if preserve_positions {
            child.request.requirements.row_address = true;
            inputs = inputs.preserve_positions();
        }
        child.open = Some(Arc::new(OpenPredicates::for_file(self, file, &inputs)));
        child.demand = Some(Arc::new(inputs));
        child.request.table_dtype = Some(file.clone());
        Ok(child)
    }
}

#[cfg(test)]
mod tests {
    use crate::compile::{EvidenceEvaluator, ScanProgram};
    use crate::format::{
        OrderedScanRequirement, PageIndexPlan, ScanHints, ScanRequirements, ZoneRankingHint,
    };
    use crate::operator::scan::ScanRequest;
    use crate::plan::{
        ColumnSelection, CompareOperator, FieldMapping, FieldOrdinal, FileDefault, PredicateId,
        SchemaProjection, col, dynamic, lit, lt,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;
    use vortex_expr::bound::and;

    #[test]
    fn reordered_file_keeps_snapshot_slots_and_physical_requirements() -> VortexResult<()> {
        let int = DType::Primitive(PType::I64, Nullability::NonNullable);
        let schema = |names: [&str; 2]| {
            DType::Struct(
                StructFields::new(FieldNames::from(names), vec![int.clone(); 2]),
                Nullability::NonNullable,
            )
        };
        let table = schema(["a", "b"]);
        let file = schema(["b", "a"]);
        let projection = SchemaProjection::try_new(&table, &file)?.unwrap();
        let narrow = ScanRequest::project_columns(
            &table,
            None,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?
        .for_expansion(EvidenceEvaluator::default_session());
        let omitted =
            |names, types| DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
        assert!(narrow.accepts_expansion(
            &table,
            &omitted(FieldNames::from(["a", "b"]), vec![int.clone(), DType::Null])
        ));
        let remapped = narrow.physical_request(&table, &file, &projection)?;
        assert!(remapped.requires_exact_schema());
        assert!(!remapped.requires_field_sources());
        assert_eq!(remapped.page_index_plan(), PageIndexPlan::OnDemand);
        assert!(remapped.accepts_expansion(&file, &file));
        assert!(!remapped.accepts_expansion(
            &file,
            &omitted(FieldNames::from(["b", "a"]), vec![DType::Null, int.clone()])
        ));
        let cutoff = Arc::new(AtomicI64::new(20));
        let current = Arc::clone(&cutoff);
        let live = dynamic(
            CompareOperator::Lt,
            move || Scalar::from(current.load(Ordering::Relaxed)).into_value(),
            int.clone(),
            true,
            col("b"),
        )
        .bind(&table)?;
        let fixed = lt(col("a"), lit(42_i64)).bind(&table)?;
        let program = Arc::new(ScanProgram::project_all(&table, Some(and(fixed, live))));
        let live_slot = program
            .dyn_updates()
            .iter()
            .position(Option::is_some)
            .unwrap();
        let request = ScanRequest::from_program(program)
            .with_requirements(ScanRequirements {
                dynamic_zone_cols: vec![FieldOrdinal(1)],
                ..ScanRequirements::default()
            })
            .with_hints(ScanHints {
                dict_cols: vec![FieldOrdinal(1)],
                ..ScanHints::default()
            });
        let session = EvidenceEvaluator::default_session();
        let expansion = request.for_expansion(session);
        cutoff.store(5, Ordering::Relaxed);
        for (source, threshold) in [
            (&expansion, 20_i64),
            (&request.for_expansion(session), 5_i64),
        ] {
            let child = source.physical_request(&table, &file, &projection)?;
            assert_eq!(child.requirements().dynamic_zone_cols, [FieldOrdinal(0)]);
            assert_eq!(child.hints().dict_cols, [FieldOrdinal(0)]);
            let demand = child.demand_for(&file);
            let expected = lt(col("b"), lit(threshold)).bind(&file)?;
            assert_eq!(
                demand.row_predicates()[live_slot].id,
                PredicateId::Filter(live_slot)
            );
            assert_eq!(demand.row_predicates()[live_slot].expression, expected);
            assert_eq!(child.open_conjuncts()[live_slot].eval, expected);
            assert_eq!(child.static_conjuncts().count(), 1);
            assert_eq!(
                child.static_conjuncts().next().unwrap().eval,
                lt(col("a"), lit(42_i64)).bind(&file)?
            );
        }
        Ok(())
    }

    #[test]
    fn widened_first_filter_cannot_renumber_a_surviving_dynamic_slot() -> VortexResult<()> {
        let int = DType::Primitive(PType::I64, Nullability::NonNullable);
        let table = DType::Struct(
            StructFields::new(FieldNames::from(["a", "b"]), vec![int.clone(); 2]),
            Nullability::NonNullable,
        );
        let file = DType::Struct(
            StructFields::new(
                FieldNames::from(["unused", "b", "a"]),
                vec![
                    int.clone(),
                    int.clone(),
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let projection = SchemaProjection::try_new(&table, &file)?.unwrap();
        let live = dynamic(
            CompareOperator::Lt,
            || Scalar::from(20_i64).into_value(),
            int,
            true,
            col("b"),
        )
        .bind(&table)?;
        let fixed = lt(col("a"), lit(42_i64)).bind(&table)?;
        let program = ScanProgram::compile(
            &table,
            Some(and(fixed, live)),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        assert!(program.dyn_updates()[1].is_some());
        let expansion = ScanRequest::from_program(Arc::new(program))
            .for_expansion(EvidenceEvaluator::default_session());
        let child = expansion.physical_request(&table, &file, &projection)?;
        let demand = child.demand_for(&file);
        assert_eq!(demand.row_predicates().len(), 1);
        assert_eq!(demand.row_predicates()[0].id, PredicateId::Filter(1));
        assert!(child.static_conjuncts().next().is_none());
        assert_eq!(
            child.open_conjuncts()[0].eval,
            lt(col("b"), lit(20_i64)).bind(&file)?
        );
        let columns = child.physical_columns();
        assert!(!columns.contains_field(FieldOrdinal(0), &file));
        assert!(columns.contains_field(FieldOrdinal(1), &file));
        assert!(columns.contains_field(FieldOrdinal(2), &file));
        Ok(())
    }

    #[test]
    fn physical_request_respects_ordering_and_stats_semantics_for_all_field_mappings()
    -> VortexResult<()> {
        let i32_nn = DType::Primitive(PType::I32, Nullability::NonNullable);
        let i64_nn = DType::Primitive(PType::I64, Nullability::NonNullable);
        let i64_n = DType::Primitive(PType::I64, Nullability::Nullable);

        let file = DType::Struct(
            StructFields::new(
                FieldNames::from(["unchanged", "widen_src", "coalesce_src"]),
                vec![i64_nn.clone(), i32_nn.clone(), i64_n.clone()],
            ),
            Nullability::NonNullable,
        );
        let table = DType::Struct(
            StructFields::new(
                FieldNames::from([
                    "unchanged",
                    "widened",
                    "const_col",
                    "const_default",
                    "rowid_col",
                    "rowid_default",
                    "coalesced_const",
                    "coalesced_rowid",
                ]),
                vec![
                    i64_nn.clone(),
                    i64_nn.clone(),
                    i64_nn.clone(),
                    i64_nn.clone(),
                    i64_nn.clone(),
                    i64_nn.clone(),
                    i64_nn.clone(),
                    i64_nn.clone(),
                ],
            ),
            Nullability::NonNullable,
        );
        let mappings = vec![
            FieldMapping::Physical(FieldOrdinal(0)),
            FieldMapping::Physical(FieldOrdinal(1)),
            FieldMapping::Constant(Scalar::from(7_i64)),
            FieldMapping::FileDefault {
                source: None,
                default: FileDefault::Constant(9),
            },
            FieldMapping::RowId { base_row_id: 100 },
            FieldMapping::FileDefault {
                source: None,
                default: FileDefault::RowId(200),
            },
            FieldMapping::FileDefault {
                source: Some(FieldOrdinal(2)),
                default: FileDefault::Constant(5),
            },
            FieldMapping::FileDefault {
                source: Some(FieldOrdinal(2)),
                default: FileDefault::RowId(300),
            },
        ];
        let projection = SchemaProjection::from_mappings(&table, &file, mappings).unwrap();
        let session = EvidenceEvaluator::default_session();

        let make_ordered = |col: usize, descending: bool| {
            ScanRequest::new(None, crate::plan::Emit::project_all(&table))
                .with_requirements(ScanRequirements {
                    ordered: Some(OrderedScanRequirement {
                        column: FieldOrdinal(col),
                        descending,
                        verify_within_zones: false,
                        fine_zones: false,
                    }),
                    ..Default::default()
                })
                .for_expansion(session)
                .physical_request(&table, &file, &projection)
        };

        // Unchanged and monotonically widened physical columns remap `order.column`.
        let child = make_ordered(0, true)?;
        assert_eq!(
            child.requirements().ordered.unwrap().column,
            FieldOrdinal(0)
        );
        let child = make_ordered(1, false)?;
        assert_eq!(
            child.requirements().ordered.unwrap().column,
            FieldOrdinal(1)
        );

        // Constant columns (explicit or sourceless FileDefault::Constant) drop ordering in both directions,
        // while keeping `requires_field_sources()` sticky for the synchronous ordered consumer.
        for col in [2, 3] {
            for desc in [false, true] {
                let child = make_ordered(col, desc)?;
                assert!(child.requirements().ordered.is_none());
                assert!(child.requires_field_sources());
                assert_eq!(child.page_index_plan(), PageIndexPlan::AtOpen);
            }
        }

        // FieldMapping::RowId resets per partition without `file_row_offset()`, so it is Unordered.
        assert!(make_ordered(4, false).is_err());
        assert!(make_ordered(4, true).is_err());

        // Sourceless FileDefault::RowId uses `file_row_offset()`: ascending drops ordering (keeping
        // `requires_field_sources()` sticky), while descending MUST error.
        let asc_rowid = make_ordered(5, false)?;
        assert!(asc_rowid.requirements().ordered.is_none());
        assert!(asc_rowid.requires_field_sources());
        assert_eq!(asc_rowid.page_index_plan(), PageIndexPlan::AtOpen);
        assert!(make_ordered(5, true).is_err());

        // Nullable physical struct interleaves struct-level NULLs: only NULL Constant stays Constant.
        let nullable_file = file.as_nullable();
        let nullable_table = DType::Struct(
            StructFields::new(
                FieldNames::from(["unchanged", "null_const", "non_null_const", "rowid_default"]),
                vec![i64_n.clone(), i64_n.clone(), i64_n.clone(), i64_n.clone()],
            ),
            Nullability::Nullable,
        );
        let nullable_proj = SchemaProjection::from_mappings(
            &nullable_table,
            &nullable_file,
            vec![
                FieldMapping::Physical(FieldOrdinal(0)),
                FieldMapping::Constant(Scalar::null(i64_n.clone())),
                FieldMapping::Constant(Scalar::from(7_i64).into_nullable()),
                FieldMapping::FileDefault {
                    source: None,
                    default: FileDefault::RowId(100),
                },
            ],
        )
        .unwrap();
        let make_nullable_ordered = |col: usize| {
            ScanRequest::new(None, crate::plan::Emit::project_all(&nullable_table))
                .with_requirements(ScanRequirements {
                    ordered: Some(OrderedScanRequirement {
                        column: FieldOrdinal(col),
                        descending: false,
                        verify_within_zones: false,
                        fine_zones: false,
                    }),
                    ..Default::default()
                })
                .for_expansion(session)
                .physical_request(&nullable_table, &nullable_file, &nullable_proj)
        };
        assert!(make_nullable_ordered(0).is_err());
        let null_const_ordered = make_nullable_ordered(1)?;
        assert!(null_const_ordered.requirements().ordered.is_none());
        assert!(null_const_ordered.requires_field_sources());
        assert!(make_nullable_ordered(2).is_err());
        assert!(make_nullable_ordered(3).is_err());

        // Coalesced FileDefault { source: Some(_), .. } MUST error in both directions.
        for col in [6, 7] {
            assert!(make_ordered(col, false).is_err());
            assert!(make_ordered(col, true).is_err());
        }

        // dynamic_zone_cols, dict_cols, and zone_order keep ONLY unchanged physical columns.
        let all_cols: Vec<FieldOrdinal> = (0..8).map(FieldOrdinal).collect();
        let hinted = ScanRequest::new(None, crate::plan::Emit::project_all(&table))
            .with_requirements(ScanRequirements {
                dynamic_zone_cols: all_cols.clone(),
                ..Default::default()
            })
            .with_hints(ScanHints {
                dict_cols: all_cols,
                zone_order: Some(ZoneRankingHint {
                    column: FieldOrdinal(1), // widened -> dropped
                    descending: false,
                    nulls_first: false,
                }),
                ..Default::default()
            })
            .for_expansion(session)
            .physical_request(&table, &file, &projection)?;
        assert_eq!(hinted.requirements().dynamic_zone_cols, [FieldOrdinal(0)]);
        assert_eq!(hinted.hints().dict_cols, [FieldOrdinal(0)]);
        assert!(hinted.hints().zone_order.is_none());
        assert!(hinted.requires_exact_schema());
        assert!(!hinted.requires_field_sources());
        assert_eq!(hinted.page_index_plan(), PageIndexPlan::OnDemand);
        Ok(())
    }
}
