//! Multi-column and variable-width byte-comparable sort-key encoding powered by `vortex-row`.
//!
//! Defines [`SortKeyColumn`], [`CompositeKeySpec`], [`RowKey`], [`RowKeyView`], and [`RowKeyTable`]:
//! - Converts `N` columnar arrays (or single-row [`Scalar`] tuples) into a single contiguous
//!   `ListViewArray<u8>` via [`RowEncoder`] with independent per-column `ASC`/`DESC` and
//!   `NULLS FIRST`/`NULLS LAST`.
//! - [`RowKeyTable`] retains the contiguous `Buffer<u8>`, `Buffer<u32>` offsets, and `Buffer<u32>`
//!   sizes directly from `ListViewArray` so tournament comparisons index `&[u8]` slices in place
//!   with **zero per-row `Vec<u8>` or `String` heap allocations**!

use std::cmp::Ordering;
use std::ops::Range;

use smallvec::SmallVec;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::arrays::{ConstantArray, ListViewArray, PrimitiveArray};
#[cfg(feature = "probe")]
use vortex_array::dtype::DType;
#[cfg(feature = "probe")]
use vortex_array::match_each_float_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
#[cfg(feature = "probe")]
use vortex_mask::Mask;
use vortex_row::{RowEncoder, RowEncodingOptions, RowSortField};

use crate::kernel::{KeyEncode, NullsOrder, ProbeKey, SortDirection, SortOrder, ZoneKeySpan};
#[cfg(feature = "probe")]
#[cfg(test)]
use crate::kernel::{RowSet, ZoneGallop};
use crate::plan::{ColumnSelection, FieldOrdinal};

/// Per-column sort-key descriptor (`field` + independent `order`: `ASC/DESC` and `NULLS FIRST/LAST`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct SortKeyColumn {
    pub field: FieldOrdinal,
    pub order: SortOrder,
}

impl SortKeyColumn {
    /// Creates a `SortKeyColumn` with an explicit [`FieldOrdinal`] and [`SortOrder`].
    #[must_use]
    pub const fn new(field: FieldOrdinal, order: SortOrder) -> Self {
        Self { field, order }
    }

    /// Creates an ascending `NULLS LAST` sort-key column (`SQL` default).
    #[must_use]
    pub const fn ascending(field: FieldOrdinal) -> Self {
        Self {
            field,
            order: SortOrder::ascending_sql(),
        }
    }

    /// Creates a descending `NULLS LAST` sort-key column.
    #[must_use]
    pub const fn descending(field: FieldOrdinal) -> Self {
        Self {
            field,
            order: SortOrder {
                direction: SortDirection::Descending,
                nulls: NullsOrder::Last,
                null_eq: false,
                nan_eq: false,
            },
        }
    }

    /// Overrides the `NULLS FIRST` / `NULLS LAST` placement on this column.
    #[must_use]
    pub const fn with_nulls(mut self, nulls: NullsOrder) -> Self {
        self.order.nulls = nulls;
        self
    }

    /// Converts this column's [`SortOrder`] into the corresponding [`RowSortField`].
    #[must_use]
    #[inline]
    pub const fn to_row_sort_field(self) -> RowSortField {
        RowSortField::new(
            matches!(self.order.direction, SortDirection::Descending),
            matches!(self.order.nulls, NullsOrder::First),
        )
    }
}

/// Multi-column (or single-column general-type) sort-key specification backed by [`RowEncoder`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CompositeKeySpec {
    columns: SmallVec<[SortKeyColumn; 4]>,
    encoder: RowEncoder,
}

impl CompositeKeySpec {
    /// Constructs a `CompositeKeySpec` from one or more [`SortKeyColumn`]s.
    ///
    /// # Errors
    /// Returns an error if `columns` is empty.
    pub fn try_new(columns: impl IntoIterator<Item = SortKeyColumn>) -> VortexResult<Self> {
        let cols: SmallVec<[SortKeyColumn; 4]> = columns.into_iter().collect();
        if cols.is_empty() {
            vortex_bail!("CompositeKeySpec requires at least one SortKeyColumn");
        }
        let opts =
            RowEncodingOptions::new(cols.iter().copied().map(SortKeyColumn::to_row_sort_field));
        Ok(Self {
            columns: cols,
            encoder: RowEncoder::with_options(opts),
        })
    }

    /// Constructs a `CompositeKeySpec` for a single column (`FieldOrdinal`, `SortOrder`).
    #[must_use]
    pub fn single(field: FieldOrdinal, order: SortOrder) -> Self {
        let col = SortKeyColumn::new(field, order);
        let opts = RowEncodingOptions::new([col.to_row_sort_field()]);
        Self {
            columns: SmallVec::from_buf_and_len([col, col, col, col], 1),
            encoder: RowEncoder::with_options(opts),
        }
    }

    /// Ordered [`SortKeyColumn`]s in this composite sort key (`len >= 1`).
    #[must_use]
    #[inline]
    pub fn columns(&self) -> &[SortKeyColumn] {
        &self.columns
    }

    /// Number of key columns (`>= 1`).
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// Always `false` because a valid `CompositeKeySpec` has at least one column.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Leading key column (`columns[0]`).
    #[must_use]
    #[inline]
    pub fn leading(&self) -> SortKeyColumn {
        self.columns[0]
    }

    /// Returns a [`ColumnSelection`] selecting all unique key columns in this specification.
    #[must_use]
    pub fn column_selection(&self) -> ColumnSelection {
        let mut ids = Vec::with_capacity(self.columns.len());
        for c in &self.columns {
            if !ids.contains(&c.field) {
                ids.push(c.field);
            }
        }
        ColumnSelection::from_indices(ids)
    }

    /// Returns the ordered [`FieldOrdinal`]s corresponding 1-to-1 with `self.columns()`.
    #[must_use]
    pub fn field_ordinals(&self) -> SmallVec<[FieldOrdinal; 4]> {
        self.columns.iter().map(|c| c.field).collect()
    }

    /// Borrows the pre-configured [`RowEncoder`].
    #[must_use]
    #[inline]
    pub const fn encoder(&self) -> &RowEncoder {
        &self.encoder
    }

    /// Encodes `cols` (one equal-length `ArrayRef` per key column) into a zero-alloc [`RowKeyTable`].
    pub fn encode_columns(
        &self,
        cols: &[ArrayRef],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowKeyTable> {
        vortex_ensure!(
            cols.len() == self.columns.len(),
            "CompositeKeySpec expected {} key columns, got {}",
            self.columns.len(),
            cols.len()
        );
        if cols.first().is_some_and(ArrayRef::is_empty) {
            return Ok(RowKeyTable::empty());
        }
        let lv = self.encoder.encode(cols, ctx)?;
        RowKeyTable::from_list_view(lv, ctx)
    }

    /// A byte-encoded probe wave is shared by all runs. A different field
    /// width changes both the key and the padding of a null prefix.
    #[cfg(feature = "probe")]
    pub(crate) fn bind_probe_runs<'a>(
        &self,
        mut roots: impl Iterator<Item = &'a DType>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<RowKey>> {
        let Some(first) = roots.next() else {
            return Ok(None);
        };
        let resolve = |root: &DType, field: FieldOrdinal| {
            match root {
                DType::Struct(fields, _) => fields.field_by_index(field.0),
                _ if field.0 == 0 => Some(root.clone()),
                _ => None,
            }
            .ok_or_else(|| vortex_err!("missing composite key field {}", field.0))
        };
        let types = self
            .columns
            .iter()
            .map(|key| resolve(first, key.field))
            .collect::<VortexResult<SmallVec<[_; 4]>>>()?;
        for root in roots {
            for (column, expected) in self.columns.iter().zip(&types) {
                let actual = resolve(root, column.field)?;
                vortex_ensure!(
                    expected.eq_ignore_nullability(&actual),
                    "inconsistent composite key field {}: expected {expected}, got {actual}",
                    column.field.0
                );
            }
        }
        if self.leading().order.null_eq {
            return self
                .encode_prefix_scalars(&[Scalar::null(types[0].as_nullable())], ctx)
                .map(Some);
        }
        Ok(None)
    }

    /// Match sorted distinct encoded keys against the complete sorted row
    /// domain, including ineligible rows in the ordering.
    #[cfg(all(test, feature = "probe"))]
    #[allow(dead_code)]
    pub(crate) fn probe_sorted(
        &self,
        cols: &[ArrayRef],
        probe_bytes: &[&[u8]],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let (table, eligible) = self.encode_probe_columns(cols, ctx)?;
        let n = table.len();
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(probe_bytes.len());
        let mut cursor = 0usize;

        for &target_key in probe_bytes {
            if cursor >= n {
                break;
            }
            let lo =
                ZoneGallop::partition_point_from(cursor, n, |idx| table.bytes_at(idx) < target_key);
            cursor = lo;
            if lo < n && table.bytes_at(lo) == target_key {
                let hi = ZoneGallop::partition_point_from(lo, n, |idx| {
                    table.bytes_at(idx) == target_key
                });
                // Equal encodings share null and NaN status in every key column.
                if eligible.value(lo) {
                    runs.push(lo as u64..hi as u64);
                }
                cursor = hi;
            }
        }
        Ok(RowSet::from_ranges(runs))
    }

    /// Keep the full physical order for seeking, including nonmatching rows.
    /// Build the match mask once per batch. Non-nullable integer keys need no bitmap.
    #[cfg(feature = "probe")]
    pub(crate) fn encode_probe_columns(
        &self,
        cols: &[ArrayRef],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<(RowKeyTable, Mask)> {
        let table = self.encode_columns(cols, ctx)?;
        let mut eligible = Mask::new_true(table.len());
        for (key, col) in self.columns.iter().zip(cols) {
            let reject_nan = !key.order.nan_eq && col.dtype().is_float();
            if !reject_nan && (key.order.null_eq || !col.dtype().is_nullable()) {
                continue;
            }
            let valid = col.validity()?.execute_mask(table.len(), ctx)?;
            if !key.order.null_eq {
                eligible = eligible & &valid;
            }
            if reject_nan {
                let values = col.clone().execute::<PrimitiveArray>(ctx)?;
                let nan = match_each_float_ptype!(values.ptype(), |F| {
                    Mask::from_iter(values.as_slice::<F>().iter().map(|x| x.is_nan()))
                });
                // A null slot can contain arbitrary bits, including a NaN.
                let rejected = if key.order.null_eq { nan & &valid } else { nan };
                eligible = eligible.bitand_not(&rejected);
            }
        }
        Ok((table, eligible))
    }

    /// Encodes a single-row composite tuple of [`Scalar`]s into an owned [`RowKey`].
    pub fn encode_scalars(
        &self,
        scalars: &[Scalar],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowKey> {
        vortex_ensure!(
            scalars.len() == self.columns.len(),
            "CompositeKeySpec::encode_scalars expected {} scalars, got {}",
            self.columns.len(),
            scalars.len()
        );
        let cols: Vec<ArrayRef> = scalars
            .iter()
            .map(|s| ConstantArray::new(s.clone(), 1).into_array())
            .collect();
        let table = self.encode_columns(&cols, ctx)?;
        Ok(table.key_at(0))
    }

    /// Encodes a batch of composite [`Scalar`] tuples into a contiguous [`RowKeyTable`] in a single
    /// vectorized [`RowEncoder`] pass, returning ordered [`RowKey`] handles sharing one `ByteBuffer`!
    pub fn encode_scalar_rows(
        &self,
        rows: &[Vec<Scalar>],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<RowKey>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ncols = self.columns.len();
        for (r_idx, row) in rows.iter().enumerate() {
            vortex_ensure!(
                row.len() == ncols,
                "Row {r_idx} has {} scalars, expected {ncols}",
                row.len()
            );
        }
        let nrows = rows.len();
        let mut cols = Vec::with_capacity(ncols);
        for c_idx in 0..ncols {
            let dt = rows[0][c_idx].dtype();
            let mut builder = vortex_array::builders::builder_with_capacity_in(
                dt,
                nrows,
                vortex_array::memory::BufferAllocatorRef::static_ref(),
            );
            for row in rows {
                builder.append_scalar(&row[c_idx])?;
            }
            cols.push(builder.finish());
        }
        let table = self.encode_columns(&cols, ctx)?;
        Ok((0..nrows).map(|i| table.key_at(i)).collect())
    }

    /// Encodes ONLY a prefix `scalars[0..k]` (`1 <= k <= self.len()`) using the first `k`
    /// [`RowSortField`]s of this specification!
    ///
    /// Because `vortex-row` concatenates each column's byte-comparable representation left-to-right:
    /// - For any two tuples `a` and `b` whose leading column `k0` differs (`a.k0 != b.k0`),
    ///   `encode_prefix(&[a.k0]) < encode_prefix(&[b.k0])` holds **if and only if** the full
    ///   composite row keys satisfy `encode_full(a) < encode_full(b)`!
    /// - Crucially, if `zone_a.max_k0 == zone_b.min_k0`, their encoded prefixes compare
    ///   `Ordering::Equal` (NOT `Ordering::Less`), so [`crate::kernel::LoserTree::check_passthrough_zone`]
    ///   conservatively and **soundly** rejects zero-decode `PassthroughZone` whenever leading keys
    ///   tie at a zone boundary and routes the boundary zones through full multi-column `Merge`!
    pub fn encode_prefix_scalars(
        &self,
        scalars: &[Scalar],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowKey> {
        vortex_ensure!(
            !scalars.is_empty() && scalars.len() <= self.columns.len(),
            "CompositeKeySpec::encode_prefix_scalars requires 1..={} scalars, got {}",
            self.columns.len(),
            scalars.len()
        );
        let prefix_fields = self.columns[..scalars.len()]
            .iter()
            .copied()
            .map(SortKeyColumn::to_row_sort_field);
        let cols: Vec<ArrayRef> = scalars
            .iter()
            .map(|s| ConstantArray::new(s.clone(), 1).into_array())
            .collect();
        let lv = RowEncoder::new(prefix_fields).encode(&cols, ctx)?;
        let table = RowKeyTable::from_list_view(lv, ctx)?;
        Ok(table.key_at(0))
    }

    /// Converts leading-column `(Range<u64>, ZoneKeySpan<Scalar>)` bounds into conservative
    /// composite `(Range<u64>, ZoneKeySpan<RowKey>)` spans suitable for sound `PassthroughZone`
    /// and `ZoneClusterPlanner` / `ZoneGallop` pruning!
    ///
    /// Note on composite null soundness:
    /// - In `vortex-row`, each column writes its own leading null sentinel (`0x00` for `NULLS FIRST`,
    ///   `0x02`/`0xFF` for `NULLS LAST`), so a leading-column `NULL` sorts strictly before/after
    ///   all non-null leading keys regardless of trailing columns (`k1..kn`)!
    /// - Non-null leading bounds `[min_k0, max_k0]` are encoded as 1-column `RowKey` prefixes:
    ///   if `max(zone_a.k0) < min(zone_b.k0)` (in `columns[0].order`), EVERY composite tuple in
    ///   `zone_a` is strictly `<` every composite tuple in `zone_b`, making `PassthroughZone`
    ///   100% sound with zero data decode! If `max(zone_a.k0) == min(zone_b.k0)`, the encoded
    ///   prefixes compare `Equal`, preventing unsafe passthrough on overlapping leading keys!
    pub fn encode_leading_zone_spans(
        &self,
        leading_spans: &[(Range<u64>, ZoneKeySpan<Scalar>)],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<RowKey>)>> {
        let lead_field = self.leading().to_row_sort_field();
        let lead_encoder = RowEncoder::new([lead_field]);
        let mut out = Vec::with_capacity(leading_spans.len());
        let mut extrema = leading_spans
            .iter()
            .filter_map(|(_, span)| match span {
                ZoneKeySpan::Bounded { min, max, .. } => Some([min, max]),
                ZoneKeySpan::NullOnly => None,
            })
            .flatten()
            .peekable();
        let Some(first) = extrema.peek() else {
            return Ok(leading_spans
                .iter()
                .map(|(range, _)| (range.clone(), ZoneKeySpan::NullOnly))
                .collect());
        };
        let mut builder = vortex_array::builders::builder_with_capacity_in(
            &first.dtype().as_nullable(),
            leading_spans.len() * 2,
            vortex_array::memory::BufferAllocatorRef::static_ref(),
        );
        for value in extrema {
            builder.append_scalar(&value.clone().into_nullable())?;
        }
        let keys =
            RowKeyTable::from_list_view(lead_encoder.encode(&[builder.finish()], ctx)?, ctx)?;
        let mut next = 0;

        for (range, span) in leading_spans {
            match span {
                ZoneKeySpan::NullOnly => {
                    out.push((range.clone(), ZoneKeySpan::NullOnly));
                }
                ZoneKeySpan::Bounded { has_nulls, .. } => {
                    let mut min_rk = keys.key_at(next);
                    let mut max_rk = keys.key_at(next + 1);
                    next += 2;
                    if min_rk.as_bytes() > max_rk.as_bytes() {
                        std::mem::swap(&mut min_rk, &mut max_rk);
                    }
                    out.push((
                        range.clone(),
                        ZoneKeySpan::Bounded {
                            min: min_rk,
                            max: max_rk,
                            has_nulls: *has_nulls,
                        },
                    ));
                }
            }
        }
        Ok(out)
    }
}

/// Zero-copy borrowed byte-comparable row key slice from a [`RowKeyTable`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowKeyView<'a>(&'a [u8]);

impl<'a> RowKeyView<'a> {
    /// Wraps a raw `vortex-row`-encoded byte slice.
    #[must_use]
    #[inline]
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    /// Returns the underlying lexicographically byte-comparable slice.
    #[must_use]
    #[inline]
    pub const fn as_bytes(self) -> &'a [u8] {
        self.0
    }
}

/// Ref-counted byte-comparable row key (`ByteBuffer` slice; `Clone` is an $O(1)$ refcount bump
/// with **zero heap allocation**!).
///
/// Because `vortex-row` bakes per-column `descending` and `nulls_first` flags directly into the
/// encoded bytes, `RowKey` compares purely lexicographically (`self.0.as_slice().cmp(...)`)!
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowKey(ByteBuffer);

impl RowKey {
    // RowEncoder concatenates self-delimiting columns. If one bound ends
    // at a column boundary inside the other, their intervals intersect.
    #[inline]
    fn compare_prefix(&self, other: &Self, order: SortOrder) -> Ordering {
        let n = self.0.len().min(other.0.len());
        order.cmp_ord(&self.as_bytes()[..n], &other.as_bytes()[..n])
    }

    /// Wraps an already-encoded [`ByteBuffer`].
    #[must_use]
    #[inline]
    pub const fn from_buffer(buf: ByteBuffer) -> Self {
        Self(buf)
    }

    /// Copies a byte slice into a new `RowKey`.
    #[must_use]
    pub fn copy_from_slice(bytes: &[u8]) -> Self {
        Self(ByteBuffer::copy_from(bytes))
    }

    /// Borrows the encoded key bytes.
    #[must_use]
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }

    /// Borrows this key as a [`RowKeyView`].
    #[must_use]
    #[inline]
    pub fn as_view(&self) -> RowKeyView<'_> {
        RowKeyView(self.0.as_slice())
    }

    /// Consumes this key and returns the backing [`ByteBuffer`].
    #[must_use]
    #[inline]
    pub fn into_buffer(self) -> ByteBuffer {
        self.0
    }
}

impl KeyEncode for RowKey {
    #[inline]
    fn encode_le(&self, out: &mut Vec<u8>) {
        self.as_bytes().encode_le(out);
    }
}

impl ProbeKey for RowKey {
    /// `RowKey` bytes already embed per-column `ASC`/`DESC` and `NULLS FIRST`/`LAST` transformations,
    /// so `SortOrder::Ascending` compares raw bytes forward and `SortOrder::Descending` reverses if
    /// an outer caller explicitly inverts the already-encoded key stream.
    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        match order.direction {
            SortDirection::Ascending => self.as_bytes().cmp(other.as_bytes()),
            SortDirection::Descending => other.as_bytes().cmp(self.as_bytes()),
        }
    }

    // Scalar metadata carries neither the row encoder nor its sort fields.
    // Only KeySpanRequest::resolve_prefix can turn it into encoded bounds.
    fn from_scalar(_: &Scalar) -> Option<Self> {
        None
    }

    #[inline]
    fn cmp_lower(&self, other: &Self, order: SortOrder) -> Ordering {
        self.compare_prefix(other, order)
            .then_with(|| self.0.len().cmp(&other.0.len()))
    }

    #[inline]
    fn cmp_upper(&self, other: &Self, order: SortOrder) -> Ordering {
        self.compare_prefix(other, order)
            .then_with(|| other.0.len().cmp(&self.0.len()))
    }

    #[inline]
    fn upper_before(&self, lower: &Self, order: SortOrder) -> bool {
        self.compare_prefix(lower, order).is_lt()
    }
}

/// Contiguous zero-per-row-allocation table of `vortex-row`-encoded keys backed by a single
/// `ByteBuffer` (`elements`) + `Buffer<u32>` (`offsets`, `sizes`) extracted directly from
/// [`ListViewArray`].
#[derive(Clone, Debug)]
pub struct RowKeyTable {
    bytes: ByteBuffer,
    offsets: Buffer<u32>,
    sizes: Buffer<u32>,
}

impl RowKeyTable {
    /// Empty `RowKeyTable` (`0` rows).
    #[must_use]
    pub fn empty() -> Self {
        Self {
            bytes: ByteBuffer::empty(),
            offsets: Buffer::<u32>::empty(),
            sizes: Buffer::<u32>::empty(),
        }
    }

    /// Unpacks a `vortex-row` [`ListViewArray`] (`List<u8>`) into its contiguous backing buffers
    /// without copying row bytes.
    pub fn from_list_view(lv: ListViewArray, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let len = lv.len();
        if len == 0 {
            return Ok(Self::empty());
        }
        let elem_prim = lv.elements().clone().execute::<PrimitiveArray>(ctx)?;
        let off_prim = lv.offsets().clone().execute::<PrimitiveArray>(ctx)?;
        let sz_prim = lv.sizes().clone().execute::<PrimitiveArray>(ctx)?;

        let bytes = elem_prim.into_buffer::<u8>().into_byte_buffer();
        let offsets = prim_to_u32_buffer(off_prim)?;
        let sizes = prim_to_u32_buffer(sz_prim)?;
        vortex_ensure!(
            offsets.len() == len && sizes.len() == len,
            "RowKeyTable offsets/sizes length ({}/{}) != row count {len}",
            offsets.len(),
            sizes.len()
        );
        Ok(Self {
            bytes,
            offsets,
            sizes,
        })
    }

    /// Number of encoded rows in this table.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len()
    }

    /// Returns `true` when this table contains zero rows.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    /// Restrict the row directory while retaining absolute offsets into the shared bytes.
    #[must_use]
    pub fn slice(&self, rows: Range<usize>) -> Self {
        Self {
            bytes: self.bytes.clone(),
            offsets: self.offsets.slice(rows.clone()),
            sizes: self.sizes.slice(rows),
        }
    }

    /// Zero-copy `&[u8]` slice for row `idx`.
    #[must_use]
    #[inline]
    pub fn bytes_at(&self, idx: usize) -> &[u8] {
        let start = self.offsets[idx] as usize;
        let len = self.sizes[idx] as usize;
        &self.bytes.as_slice()[start..start + len]
    }

    /// Zero-copy [`RowKeyView`] for row `idx`.
    #[must_use]
    #[inline]
    pub fn view_at(&self, idx: usize) -> RowKeyView<'_> {
        RowKeyView(self.bytes_at(idx))
    }

    /// $O(1)$ zero-copy ref-counted [`RowKey`] slice into `self.bytes` for row `idx`.
    #[must_use]
    #[inline]
    pub fn key_at(&self, idx: usize) -> RowKey {
        let start = self.offsets[idx] as usize;
        let len = self.sizes[idx] as usize;
        RowKey(self.bytes.slice(start..start + len))
    }
}

fn prim_to_u32_buffer(prim: PrimitiveArray) -> VortexResult<Buffer<u32>> {
    use vortex_array::dtype::PType;
    match prim.ptype() {
        PType::U32 => Ok(prim.into_buffer::<u32>()),
        PType::U64 => prim
            .as_slice::<u64>()
            .iter()
            .map(|&v| u32::try_from(v).map_err(|_| vortex_err!("ListView u64 index exceeds u32")))
            .collect::<VortexResult<Buffer<u32>>>(),
        PType::I32 => prim
            .as_slice::<i32>()
            .iter()
            .map(|&v| u32::try_from(v).map_err(|_| vortex_err!("ListView negative i32 index {v}")))
            .collect::<VortexResult<Buffer<u32>>>(),
        PType::I64 => prim
            .as_slice::<i64>()
            .iter()
            .map(|&v| u32::try_from(v).map_err(|_| vortex_err!("ListView i64 index out of u32")))
            .collect::<VortexResult<Buffer<u32>>>(),
        PType::U16 => Ok(prim
            .as_slice::<u16>()
            .iter()
            .map(|&v| u32::from(v))
            .collect()),
        PType::U8 => Ok(prim
            .as_slice::<u8>()
            .iter()
            .map(|&v| u32::from(v))
            .collect()),
        other => vortex_bail!("Unsupported ListView offset/size PType {other}"),
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use vortex_array::arrays::{
        DecimalArray, FixedSizeListArray, PrimitiveArray, StructArray, VarBinViewArray,
    };
    use vortex_array::dtype::{DType, DecimalDType, FieldNames, Nullability};
    use vortex_array::validity::Validity;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_buffer::BitBuffer;
    use vortex_error::VortexResult;

    use crate::kernel::{
        DuplicateKeyPolicy, LoserTree, NullsOrder, ProbeKey, SortOrder, ZoneKeySpan,
    };
    use crate::plan::FieldOrdinal;

    use super::{CompositeKeySpec, SortKeyColumn};

    fn cmp_opt_ord<T: Ord>(a: &Option<T>, b: &Option<T>, asc: bool, nulls_first: bool) -> Ordering {
        match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => {
                if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (Some(_), None) => {
                if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Some(va), Some(vb)) => {
                if asc {
                    va.cmp(vb)
                } else {
                    vb.cmp(va)
                }
            }
        }
    }

    #[test]
    fn composite_row_key_oracle_mixed_asc_desc_nulls_and_complex_types() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());

        // 1. Differential tuple-order oracle on `(tenant_id: Utf8? ASC NULLS LAST, ts: i64? DESC NULLS FIRST, seq: i64? ASC NULLS FIRST)`
        //    covering empty strings, multi-block (>32B) strings, negative/positive integers, and nulls at every position!
        let tenants: Vec<Option<&str>> = vec![
            None,
            Some(""),
            Some("acme"),
            Some("acme"),
            Some("acme"),
            Some("acme"),
            Some("acme-enterprise-tenant-with-more-than-thirty-two-bytes-01"),
            Some("acme-enterprise-tenant-with-more-than-thirty-two-bytes-02"),
            Some("zeta"),
            None,
        ];
        let timestamps: Vec<Option<i64>> = vec![
            Some(100),
            Some(-50),
            None,
            Some(9_000),
            Some(9_000),
            Some(-10),
            Some(500),
            Some(500),
            None,
            None,
        ];
        let seqs: Vec<Option<i64>> = vec![
            Some(1),
            Some(0),
            Some(5),
            None,
            Some(42),
            Some(7),
            Some(1),
            Some(1),
            Some(99),
            None,
        ];

        let tenant_arr =
            VarBinViewArray::from_iter(tenants.clone(), DType::Utf8(Nullability::Nullable))
                .into_array();
        let ts_arr = PrimitiveArray::from_option_iter(timestamps.clone()).into_array();
        let seq_arr = PrimitiveArray::from_option_iter(seqs.clone()).into_array();

        let spec = CompositeKeySpec::try_new([
            SortKeyColumn::ascending(FieldOrdinal(0)).with_nulls(NullsOrder::Last),
            SortKeyColumn::descending(FieldOrdinal(1)).with_nulls(NullsOrder::First),
            SortKeyColumn::ascending(FieldOrdinal(2)).with_nulls(NullsOrder::First),
        ])?;

        let table = spec.encode_columns(&[tenant_arr, ts_arr, seq_arr], &mut ctx)?;
        assert_eq!(table.len(), tenants.len());

        for i in 0..tenants.len() {
            for j in 0..tenants.len() {
                let oracle = cmp_opt_ord(&tenants[i], &tenants[j], true, false)
                    .then_with(|| cmp_opt_ord(&timestamps[i], &timestamps[j], false, true))
                    .then_with(|| cmp_opt_ord(&seqs[i], &seqs[j], true, true));
                assert_eq!(
                    table.bytes_at(i).cmp(table.bytes_at(j)),
                    oracle,
                    "Composite vortex-row mismatch at ({i}, {j})"
                );
            }
        }

        // 2. Complex key types: `(price: Decimal(12, 2) DESC NULLS LAST, meta: Struct{tier: i32, tag: Utf8} ASC, vec: FixedSizeList<i32, 2> DESC)`
        let dec_dtype = DecimalDType::new(12, 2);
        let dec_arr = DecimalArray::from_option_iter(
            [Some(-1500_i64), Some(0), Some(25_000), None],
            dec_dtype,
        )
        .into_array();
        let tier_arr = PrimitiveArray::from_iter([1_i32, 2, 2, 1]).into_array();
        let tag_arr =
            VarBinViewArray::from_iter_str(["gold", "alpha", "beta", "gold"]).into_array();
        let meta_struct = StructArray::try_new(
            FieldNames::from(["tier", "tag"]),
            vec![tier_arr, tag_arr],
            4,
            Validity::NonNullable,
        )?
        .into_array();
        let fsl_elems = PrimitiveArray::from_iter([10_i32, 20, 10, 50, 10, 50, 99, 1]).into_array();
        let fsl_arr = FixedSizeListArray::try_new(
            fsl_elems,
            2,
            Validity::from(BitBuffer::from_iter([true, true, true, true])),
            4,
        )?
        .into_array();

        let complex_spec = CompositeKeySpec::try_new([
            SortKeyColumn::descending(FieldOrdinal(0)).with_nulls(NullsOrder::Last),
            SortKeyColumn::ascending(FieldOrdinal(1)),
            SortKeyColumn::descending(FieldOrdinal(2)),
        ])?;
        let c_tbl = complex_spec.encode_columns(&[dec_arr, meta_struct, fsl_arr], &mut ctx)?;
        // Row 2 has price=250.00 (largest -> first in DESC!), Row 1 has price=0.00, Row 0 has price=-15.00, Row 3 has NULL (NULLS LAST!)
        assert!(c_tbl.bytes_at(2) < c_tbl.bytes_at(1));
        assert!(c_tbl.bytes_at(1) < c_tbl.bytes_at(0));
        assert!(c_tbl.bytes_at(0) < c_tbl.bytes_at(3));

        // 3. Leading-prefix `PassthroughZone` soundness:
        //    - Disjoint leading keys (`"alpha".."beta"` vs `"gamma".."omega"`) -> `check_passthrough_zone == Some(0)`!
        //    - Overlapping/tying leading keys (`"alpha".."gamma"` vs `"gamma".."omega"`) -> `check_passthrough_zone == None`
        //      even if secondary keys are disjoint!
        let lead_spans_r0 = vec![(
            0..64,
            ZoneKeySpan::Bounded {
                min: "alpha".into(),
                max: "beta".into(),
                has_nulls: false,
            },
        )];
        let lead_spans_r1 = vec![(
            0..64,
            ZoneKeySpan::Bounded {
                min: "gamma".into(),
                max: "omega".into(),
                has_nulls: false,
            },
        )];
        let enc_r0 = spec.encode_leading_zone_spans(&lead_spans_r0, &mut ctx)?;
        let enc_r1 = spec.encode_leading_zone_spans(&lead_spans_r1, &mut ctx)?;
        let (
            ZoneKeySpan::Bounded {
                min: r0_min,
                max: r0_max,
                ..
            },
            ZoneKeySpan::Bounded { min: r1_min, .. },
        ) = (&enc_r0[0].1, &enc_r1[0].1)
        else {
            unreachable!();
        };
        let order = SortOrder::ascending_sql();
        let disj_tree = LoserTree::new(
            vec![Some(r0_min.clone()), Some(r1_min.clone())],
            DuplicateKeyPolicy::LastWriteWins,
            |a, b| a.cmp_order(b, order),
        );
        assert_eq!(
            disj_tree.check_passthrough_zone(r0_max, |a, b| a.cmp_order(b, order)),
            Some(0)
        );

        let tie_spans_r0 = vec![(
            0..64,
            ZoneKeySpan::Bounded {
                min: "alpha".into(),
                max: "gamma".into(),
                has_nulls: false,
            },
        )];
        let enc_tie = spec.encode_leading_zone_spans(&tie_spans_r0, &mut ctx)?;
        let ZoneKeySpan::Bounded {
            min: tie_min,
            max: tie_max,
            ..
        } = &enc_tie[0].1
        else {
            unreachable!();
        };
        let tie_tree = LoserTree::new(
            vec![Some(tie_min.clone()), Some(r1_min.clone())],
            DuplicateKeyPolicy::LastWriteWins,
            |a, b| a.cmp_order(b, order),
        );
        assert_eq!(
            tie_tree.check_passthrough_zone(tie_max, |a, b| a.cmp_order(b, order)),
            None,
            "Tying leading key at zone boundary MUST block PassthroughZone!"
        );
        Ok(())
    }
}
