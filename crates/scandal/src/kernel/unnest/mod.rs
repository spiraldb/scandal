//! Expand a decoded list, keeping repeated parent values encoded as runs.
mod filter;
mod output;
mod zip;
pub(crate) use output::wrap_in_run_end;

use scandal_list::{Kind, Mapping, Resolved};

use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::list::ListArraySlotsExt;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Field, Nullability, PType};

use vortex_array::matcher::Matcher;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::condition::{Conditions, Snapshot, is_dynamic};
use crate::fields::mask::UnnestMaskSplit;
use crate::fields::{Fields, Input};
use crate::kernel::RowSet;
use crate::plan::UnnestSpec;
use crate::scan::Batch;
use filter::materialize_filter_preserving_encodings;
use scandal_vortex_kernels::fields::FieldMaskExt;
use scandal_vortex_kernels::fields::{FieldMasks, mask::rebind_bound_expr_to_dtype};
use std::sync::Arc;
use vortex_array::dtype::{FieldMask, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_functions::list_transform::ListTransform;

/// Siblings need their own field masks but share the same expanded rows.
#[derive(Clone)]
pub(crate) struct Sibling {
    pub column: usize,
    path: FieldPath,
    pub masks: Vec<FieldMask>,
}

/// The predicate and output share the same element coordinates. Only the
/// parent fields needed to decide a post-filter are required before a limit.
#[derive(Clone)]
pub(crate) struct Expansion {
    pub list_path: FieldPath,
    pub siblings: Vec<Sibling>,
    pub null_handling: crate::plan::UnnestNullHandling,
    pub element_filter: Option<BoundExpression>,
    pub post_filter: Option<VortexResult<BoundExpression>>,
    pub projection: VortexResult<BoundExpression>,
    pub element: DType,
    pub masks: UnnestMaskSplit,
    pub predicates: VortexResult<Arc<Conditions>>,
    pub column: usize,
    pub count: Input,
    post_input: Option<DType>,
    pub dynamic: bool,
}

impl Expansion {
    fn paths(&self) -> impl Iterator<Item = &FieldPath> {
        std::iter::once(&self.list_path).chain(self.siblings.iter().map(|s| &s.path))
    }

    pub fn bind(
        mut spec: UnnestSpec,
        masks: UnnestMaskSplit,
        references: &[FieldMask],
        row: &DType,
        element: &DType,
        fields: &mut Fields,
        list: &crate::fields::Field,
    ) -> VortexResult<Self> {
        // Bind nested lambdas once to the element fields the projection reads.
        if let Some(input) = &masks.virtual_input
            && input != row
            && spec.projection.contains::<ListTransform>()?
        {
            spec.projection = rebind_bound_expr_to_dtype(&spec.projection, input)?;
        }
        let dynamic = spec
            .element_filter
            .iter()
            .chain(&spec.post_filter)
            .chain([&spec.projection])
            .any(is_dynamic);
        let filter = spec.element_filter.as_ref().filter(|e| !is_dynamic(e));
        let predicates = Conditions::elements(element, filter)?;
        let post = spec
            .post_filter
            .as_ref()
            .map(FieldMasks::referenced_field_masks);
        let post_input = post.as_ref().map(|m| m.project_dtype(row));
        let mut paths = post.unwrap_or_default();
        paths.extend(spec.paths().cloned().map(FieldMask::Exact));
        let dependencies = fields.read(paths)?;
        let count = fields.input(
            &dependencies,
            &BoundExpression::new_root(fields.root.dtype.clone()),
        )?;
        let mut siblings = Vec::with_capacity(spec.zip_paths.len());
        for path in &spec.zip_paths {
            let field = fields.named(path.parts())?;
            let masks = UnnestSpec::element_inputs(&spec, path, references);
            siblings.push(Sibling {
                column: fields.take_list(&field),
                path: path.clone(),
                masks,
            });
        }
        Ok(Self {
            siblings,
            count,
            column: fields.take_list(list),
            element: element.clone(),
            list_path: spec.list_path,
            null_handling: spec.null_handling,
            element_filter: spec.element_filter,
            post_filter: spec.post_filter.map(Ok),
            projection: Ok(spec.projection),
            masks,
            predicates: Ok(Arc::new(predicates)),
            post_input,
            dynamic,
        })
    }

    // Errors belong to the expression. A preceding filter may leave no
    // elements on which to evaluate it.
    pub fn snapshot(&self, snapshot: &mut Snapshot) -> Self {
        let mut frozen = self.clone();
        if let Some(e) = frozen.element_filter.take().filter(is_dynamic) {
            frozen.predicates = snapshot
                .freeze(&e)
                .and_then(|e| Conditions::elements(&self.element, Some(&e)).map(Arc::new));
        }
        frozen.post_filter = self
            .post_filter
            .iter()
            .flatten()
            .next()
            .map(|e| snapshot.freeze(e));
        frozen.projection = snapshot.freeze(self.projection.as_ref().unwrap());
        frozen.dynamic = false;
        frozen
    }

    pub fn predicates(&self) -> VortexResult<&Arc<Conditions>> {
        self.predicates.as_ref().map_err(Clone::clone)
    }

    /// Null and empty lists may contribute a synthetic null element.
    pub fn null_passes(&self, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if !self.null_handling.preserves_nulls() {
            return Ok(false);
        }
        if self.predicates()?.is_empty() {
            return Ok(true);
        }
        let null = ConstantArray::new(Scalar::null(self.element.as_nullable()), 1).into_array();
        Ok(!self
            .predicates()?
            .select_elements(RowSet::from_range(0..1), null, ctx)?
            .0
            .is_empty())
    }

    fn input_dtype(&self, counting: bool) -> Option<&DType> {
        if counting {
            self.post_input.as_ref()
        } else {
            self.masks.virtual_input.as_ref()
        }
    }

    pub fn project(&self, decoded: Batch, ctx: &mut ExecutionCtx) -> VortexResult<Option<Batch>> {
        self.expand(decoded, None, ctx)
    }

    /// Exclusive output end for each parent, including those with no occurrences.
    pub fn ends(&self, decoded: Batch, ctx: &mut ExecutionCtx) -> VortexResult<Vec<u64>> {
        let mut ends = Vec::with_capacity(decoded.array.len());
        self.expand(decoded, Some(&mut ends), ctx)?;
        Ok(ends)
    }
}

impl Conditions {
    /// Compact the selected physical positions in step with the packed values.
    pub(crate) fn select_elements(
        &self,
        mut rows: RowSet,
        mut values: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<(RowSet, ArrayRef)> {
        for test in self.iter() {
            if rows.is_empty() {
                break;
            }
            let hits = test.filter(&values, ctx)?;
            if !hits.all_true() {
                rows = rows.try_intersect_by_rank(&hits)?;
                values = values.filter(hits)?;
            }
        }
        Ok((rows, values))
    }
}

struct NonLazyListLike;

impl Matcher for NonLazyListLike {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        array.is::<vortex_array::arrays::List>()
            || array.is::<vortex_array::arrays::ListView>()
            || array.is::<vortex_array::arrays::FixedSizeList>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        Self::matches(array).then_some(array)
    }
}

impl Expansion {
    fn expand(
        &self,
        decoded: Batch,
        counts: Option<&mut Vec<u64>>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Batch>> {
        let m = decoded.array.len();
        if m == 0 {
            return Ok(None);
        }
        if !self.siblings.is_empty() {
            return self.zip(decoded, counts, exec_ctx);
        }
        let input = ListInput::read(&decoded.array, &self.list_path, exec_ctx)?;
        let map = input.resolve(m)?;
        let elements = &input.elements;
        let synthetic = self.null_handling.preserves_nulls()
            && map.spans().any(|l| {
                l.kind() != Kind::Elements && l.unnest_count(self.null_handling, true) != 0
            })
            && self.null_passes(exec_ctx)?;
        let project = self.input_dtype(counts.is_some()).is_some() && self.masks.project_element;
        let (map, selected) =
            if map.rows().is_empty() || (!project && self.predicates()?.is_empty()) {
                (map, None)
            } else {
                let selected = select_elements(elements, map.rows(), exec_ctx.allocator())?;
                let (rows, filtered) =
                    self.predicates()?
                        .select_elements(map.rows().clone(), selected, exec_ctx)?;
                let selected = if project && !rows.is_empty() {
                    Some(materialize_filter_preserving_encodings(filtered, exec_ctx)?)
                } else {
                    None
                };
                let map = if rows.len() == map.rows().len() {
                    map
                } else {
                    map.retain(&rows)
                };
                (map, selected)
            };
        self.assemble(decoded, &map, synthetic, selected, counts, exec_ctx)
    }
}

struct ListInput {
    offsets: PrimitiveArray,
    sizes: Option<PrimitiveArray>,
    valid: Option<Vec<bool>>,
    elements: ArrayRef,
}

impl ListInput {
    fn read(root: &ArrayRef, path: &FieldPath, exec_ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let m = root.len();
        let (list_arr, ancestor_valid_bits) =
            extract_list_array_and_ancestor_validity(root, path.parts(), exec_ctx)?;
        let list_resolved = if NonLazyListLike::matches(&list_arr) {
            list_arr
        } else {
            list_arr.execute_until::<NonLazyListLike>(exec_ctx)?
        };

        // Decoded metadata is packed even when physical parent rows have gaps.
        let list_valid = list_resolved.validity()?.execute_mask(m, exec_ctx)?;
        let validity = match &ancestor_valid_bits {
            Some(ancestors) => Some(ancestors & &list_valid.to_bit_buffer()),
            None => (!list_valid.all_true()).then(|| list_valid.to_bit_buffer()),
        };
        let valid = validity
            .as_ref()
            .map(|bits| bits.iter().collect::<Vec<_>>());
        let numbers = |array: &ArrayRef, ctx: &mut ExecutionCtx| {
            array
                .clone()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(ctx)
        };
        let (offsets, sizes, elements) =
            if let Some(fsl) = list_resolved.as_opt::<vortex_array::arrays::FixedSizeList>() {
                let width = u64::from(fsl.list_size());
                (
                    PrimitiveArray::from_iter((0..=m as u64).map(|i| i * width)),
                    None,
                    fsl.elements(),
                )
            } else if let Some(list) = list_resolved.as_opt::<vortex_array::arrays::List>() {
                (numbers(list.offsets(), exec_ctx)?, None, list.elements())
            } else if let Some(view) = list_resolved.as_opt::<vortex_array::arrays::ListView>() {
                (
                    numbers(view.offsets(), exec_ctx)?,
                    Some(numbers(view.sizes(), exec_ctx)?),
                    view.elements(),
                )
            } else {
                vortex_bail!("expected list at {}", path)
            };
        Ok(Self {
            offsets,
            sizes,
            valid,
            elements: elements.clone(),
        })
    }

    fn resolve(&self, m: usize) -> VortexResult<Resolved<'_, u64>> {
        let offsets = self.offsets.as_slice::<u64>();
        let mapping = match &self.sizes {
            Some(sizes) => Mapping::Views {
                offsets,
                sizes: sizes.as_slice::<u64>(),
            },
            None => Mapping::Offsets(offsets),
        };
        mapping
            .resolve_packed(
                &RowSet::from_range(0..m as u64),
                self.valid.as_deref(),
                self.elements.len() as u64,
            )
            .map_err(|e| vortex_err!("invalid UNNEST lists: {e:?}"))
    }
}

/// Compact the physical union before filtering or replaying list views.
/// Bound sparse selection storage by the smaller of the index and mask sizes.
fn select_elements(
    elements: &ArrayRef,
    rows: &RowSet,
    alloc: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let span = rows
        .bounds()
        .ok_or_else(|| vortex_err!("Missing UNNEST elements"))?;
    let width = span.end - span.start;
    if width == rows.len() {
        return elements.slice(span.start as usize..span.end as usize);
    }
    if rows.len() <= width / u64::from(u64::BITS) {
        let mut indices = alloc.with_capacity(rows.len() as usize);
        rows.visit_runs(|run| indices.extend(run));
        return elements
            .take(PrimitiveArray::new(indices.freeze(), Validity::NonNullable).into_array());
    }
    let mask = rows
        .slice_to_mask(span.clone())
        .ok_or_else(|| vortex_err!("Missing UNNEST selection"))?;
    elements
        .slice(span.start as usize..span.end as usize)?
        .filter(mask)
}

fn extract_list_array_and_ancestor_validity(
    root: &ArrayRef,
    parts: &[Field],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<(ArrayRef, Option<BitBuffer>)> {
    let mut cur = root.clone();
    let mut valid_bits: Option<BitBuffer> = None;
    let m = root.len();

    for part in parts {
        let Field::Name(fname) = part else {
            vortex_bail!("UnnestSpec list_path must consist of Field::Name steps");
        };
        let st = cur.execute::<StructArray>(exec_ctx)?;
        let st_mask = st.validity()?.execute_mask(m, exec_ctx)?;
        if !st_mask.all_true() {
            let b = st_mask.to_bit_buffer();
            valid_bits = Some(match valid_bits {
                Some(prev) => &prev & &b,
                None => b,
            });
        }
        cur = st.unmasked_field_by_name(fname)?.clone();
    }
    Ok((cur, valid_bits))
}
