//! Sans-IO Parquet Split-Block Bloom Filter (`Sbbf` / `SbbfPushDecoder`) integration.
//!
//! Fetches and caches per-column-chunk Bloom filters lazily via `scandal::io::IoScheduler` (`IoCx`),
//! handling both 1-RTT (`bloom_filter_length` present) and 2-RTT (`bloom_filter_length` omitted)
//! `SbbfPushDecoder` state machines, and evaluates equality (`Eq` / `Or`-of-`Eq`) predicates
//! directly over Vortex `Scalar`s (zero Arrow intermediate arrays!), including unsigned `u32`/`u64`
//! bit-reinterpretation (`#151`) and IEEE-754 signed-zero (`±0.0`) dual probing (`R6`).

use std::sync::Arc;

use parking_lot::RwLock;
use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::bloom_filter::Sbbf;
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::ColumnDescriptor;
use rustc_hash::FxHashMap;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, PValue, Scalar};
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_error::VortexResult;
use vortex_functions::list_contains::{InList, ListContains, PreparedSet};

use scandal::compile::CompiledConjunct;
use scandal::io::{ObjectId, Priority};
use scandal::plan::{BooleanOperator, CompareOperator, FieldId, FieldMaskOps, FloatOrder, IoCx};

use super::metadata::{ParquetRangeSlicer, ParquetSchemaMap, pq_err};

type SbbfCacheMap = FxHashMap<(usize, usize), Option<Arc<Sbbf>>>;

/// Scan-scoped thread-safe cache of decoded Parquet Split-Block Bloom Filters (`Sbbf`),
/// keyed by `(row_group_idx, parquet_leaf_idx)`.
#[derive(Debug)]
pub struct ParquetBloomStore {
    object_id: ObjectId,
    metadata: Arc<ParquetMetaData>,
    cache: RwLock<SbbfCacheMap>,
}

impl ParquetBloomStore {
    /// Creates a new `ParquetBloomStore` for `object_id` and `metadata`.
    #[must_use]
    pub fn new(object_id: ObjectId, metadata: Arc<ParquetMetaData>) -> Self {
        Self {
            object_id,
            metadata,
            cache: RwLock::new(FxHashMap::default()),
        }
    }

    /// Tier-2 pruning waterfall (`#151`): probes SBBF Bloom filters on `candidate_rgs` **before**
    /// fetching any `ColumnIndex` or `OffsetIndex`, skipping both data pages and page-index I/O
    /// whenever a RowGroup's Bloom filter falsifies any conjunct!
    pub async fn prune_row_groups(
        &self,
        candidate_rgs: &[usize],
        conjuncts: &[CompiledConjunct],
        schema_map: &ParquetSchemaMap,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Vec<usize>> {
        if candidate_rgs.is_empty() || conjuncts.is_empty() {
            return Ok(candidate_rgs.to_vec());
        }
        let mut surviving = Vec::with_capacity(candidate_rgs.len());
        'rg_loop: for &rg_idx in candidate_rgs {
            for c in conjuncts {
                if self
                    .falsifies_row_group(rg_idx, &c.eval, schema_map, io)
                    .await?
                {
                    continue 'rg_loop;
                }
            }
            surviving.push(rg_idx);
        }
        Ok(surviving)
    }

    /// Lazily loads (or returns from cache) the `Sbbf` for `(row_group_idx, leaf_idx)` via `IoCx`.
    pub async fn get_or_load(
        &self,
        row_group_idx: usize,
        leaf_idx: usize,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Option<Arc<Sbbf>>> {
        let key = (row_group_idx, leaf_idx);
        if let Some(cached) = self.cache.read().get(&key).cloned() {
            return Ok(cached);
        }

        let col_meta = self
            .metadata
            .row_groups()
            .get(row_group_idx)
            .and_then(|rg| rg.columns().get(leaf_idx))
            .ok_or_else(|| {
                pq_err(ParquetError::IndexOutOfBound(
                    leaf_idx,
                    self.metadata.num_row_groups(),
                ))
            })?;

        let Some(offset_i64) = col_meta.bloom_filter_offset() else {
            self.cache.write().insert(key, None);
            return Ok(None);
        };
        let offset = u64::try_from(offset_i64)
            .map_err(|_| pq_err(ParquetError::General("negative bloom_filter_offset".into())))?;

        let scheduler = Arc::clone(io.scheduler());
        let sbbf = if let Some(len_i32) = col_meta.bloom_filter_length() {
            let len = u64::try_from(len_i32).map_err(|_| {
                pq_err(ParquetError::General("negative bloom_filter_length".into()))
            })?;
            let bufs = ParquetRangeSlicer::fetch_ranges(
                self.object_id,
                &[offset..offset.saturating_add(len)],
                Priority::Demand,
                &scheduler,
                io.session_mut(),
                None,
            )
            .await?;
            let Some(buf) = bufs.first() else {
                self.cache.write().insert(key, None);
                return Ok(None);
            };
            Arc::new(Sbbf::from_bytes(buf.as_ref()).map_err(pq_err)?)
        } else {
            // 2-RTT fallback when `bloom_filter_length` is omitted: fetch the <=20-byte Thrift
            // Compact `BloomFilterHeader` (`field 1 = numBytes: i32`), then fetch the bitset.
            const HEADER_ESTIMATE: u64 = 20;
            let header_bufs = ParquetRangeSlicer::fetch_ranges(
                self.object_id,
                &[offset..offset.saturating_add(HEADER_ESTIMATE)],
                Priority::Demand,
                &scheduler,
                io.session_mut(),
                None,
            )
            .await?;
            let Some(header_buf) = header_bufs.first() else {
                self.cache.write().insert(key, None);
                return Ok(None);
            };
            let Some((header_len, num_bytes)) = parse_bloom_header_bounds(header_buf.as_ref())
            else {
                self.cache.write().insert(key, None);
                return Ok(None);
            };
            let total_len = header_len.saturating_add(num_bytes);
            if total_len <= header_buf.len() as u64 {
                let slice = &header_buf.as_ref()[..usize::try_from(total_len).unwrap_or(0)];
                Arc::new(Sbbf::from_bytes(slice).map_err(pq_err)?)
            } else {
                let bitset_start = offset.saturating_add(header_len);
                let bitset_end = bitset_start.saturating_add(num_bytes);
                let bitset_bufs = ParquetRangeSlicer::fetch_ranges(
                    self.object_id,
                    &[bitset_start..bitset_end],
                    Priority::Demand,
                    &scheduler,
                    io.session_mut(),
                    None,
                )
                .await?;
                let Some(bitset_buf) = bitset_bufs.first() else {
                    self.cache.write().insert(key, None);
                    return Ok(None);
                };
                let mut combined =
                    Vec::with_capacity(usize::try_from(total_len).unwrap_or(bitset_buf.len()));
                combined
                    .extend_from_slice(&header_buf.as_ref()[..usize::try_from(header_len).unwrap_or(0)]);
                combined.extend_from_slice(bitset_buf.as_ref());
                Arc::new(Sbbf::from_bytes(&combined).map_err(pq_err)?)
            }
        };

        let mut guard = self.cache.write();
        let entry = guard.entry(key).or_insert_with(|| Some(Arc::clone(&sbbf)));
        Ok(entry.clone())
    }

    /// Evaluates whether `pred` is **definitely falsified** on `row_group_idx` by Parquet Bloom filters.
    ///
    /// Returns `Ok(true)` ONLY when every equality candidate required for `pred` to hold is
    /// definitively absent from the column chunk's `Sbbf`.
    pub async fn falsifies_row_group(
        &self,
        row_group_idx: usize,
        pred: &BoundExpression,
        schema_map: &ParquetSchemaMap,
        io: &mut IoCx<'_>,
    ) -> VortexResult<bool> {
        let mut candidates = Vec::new();
        Self::extract_conjunctive_eq_sets(pred, &mut candidates);
        if candidates.is_empty() {
            return Ok(false);
        }

        let parquet_schema = self.metadata.file_metadata().schema_descr();

        for eq_clause in candidates {
            let Some(leaf_range) = schema_map.leaf_range(eq_clause.col) else {
                continue;
            };
            // Only single-leaf non-repeated columns map 1:1 to a single leaf Bloom filter.
            if leaf_range.len() != 1 {
                continue;
            }
            let leaf_idx = leaf_range.start;
            let col_descr = parquet_schema.column(leaf_idx);
            if col_descr.max_rep_level() > 0 {
                continue;
            }

            let Some(sbbf) = self.get_or_load(row_group_idx, leaf_idx, io).await? else {
                continue;
            };

            if Self::all_literals_absent(
                &sbbf,
                col_descr.as_ref(),
                &eq_clause.literals,
                eq_clause.float_order,
            ) {
                return Ok(true);
            }
        }

        Ok(false)
    }

    fn all_literals_absent(
        sbbf: &Sbbf,
        col_descr: &ColumnDescriptor,
        literals: &[Scalar],
        float_order: FloatOrder,
    ) -> bool {
        if literals.is_empty() {
            return false;
        }
        for lit in literals {
            if lit.is_null() {
                return false;
            }
            let Some(might_contain) = Self::probe_scalar(sbbf, col_descr, lit, float_order) else {
                return false;
            };
            if might_contain {
                return false;
            }
        }
        true
    }

    /// Probes `sbbf` directly for `scalar` using Parquet physical bit representations (zero Arrow arrays!):
    /// - Reinterprets unsigned `U8`/`U16`/`U32` into physical `i32` bits and `U64` into physical `i64` bits (`#151`)!
    /// - Rejects `NaN` (`None`) and checks both `+0.0` and `-0.0` under IEEE-754 `FloatOrder::Ieee754` (`R6`)!
    fn probe_scalar(
        sbbf: &Sbbf,
        col_descr: &ColumnDescriptor,
        scalar: &Scalar,
        float_order: FloatOrder,
    ) -> Option<bool> {
        let storage = match scalar.as_extension_opt() {
            Some(ext) => ext.to_storage_scalar(),
            None => scalar.clone(),
        };

        match col_descr.physical_type() {
            PhysicalType::BOOLEAN => {
                let v = storage.as_bool_opt()?.value()?;
                Some(sbbf.check(&v))
            }
            PhysicalType::INT32 => {
                let phys_i32 = Self::scalar_to_parquet_i32(&storage, col_descr)?;
                Some(sbbf.check(&phys_i32))
            }
            PhysicalType::INT64 => {
                let phys_i64 = Self::scalar_to_parquet_i64(&storage, col_descr)?;
                Some(sbbf.check(&phys_i64))
            }
            PhysicalType::FLOAT => {
                let v = Self::scalar_as_f32(&storage)?;
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    // xxHash64 hashes `+0.0` and `-0.0` differently; check both whenever `-0.0 == +0.0`!
                    Some(sbbf.check(&0.0_f32) || sbbf.check(&(-0.0_f32)))
                } else {
                    Some(sbbf.check(&v))
                }
            }
            PhysicalType::DOUBLE => {
                let v = Self::scalar_as_f64(&storage)?;
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    Some(sbbf.check(&0.0_f64) || sbbf.check(&(-0.0_f64)))
                } else {
                    Some(sbbf.check(&v))
                }
            }
            PhysicalType::BYTE_ARRAY => {
                if let Some(s) = storage.as_utf8_opt() {
                    let val = s.value()?;
                    return Some(sbbf.check(val.as_bytes()));
                }
                if let Some(b) = storage.as_binary_opt() {
                    let val = b.value()?;
                    return Some(sbbf.check(val.as_slice()));
                }
                None
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                let type_len = usize::try_from(col_descr.type_length()).ok()?;
                if let Some(b) = storage.as_binary_opt() {
                    let val = b.value()?;
                    if val.len() != type_len {
                        return None;
                    }
                    return Some(sbbf.check(val.as_slice()));
                }
                if storage.dtype().is_fixed_size_list()
                    && let Some(elems) = storage.as_list_opt().and_then(|l| l.elements())
                    && elems.len() == type_len
                {
                    let mut bytes = Vec::with_capacity(type_len);
                    for elem in elems {
                        let PValue::U8(b) = elem.as_primitive_opt()?.pvalue()? else {
                            return None;
                        };
                        bytes.push(b);
                    }
                    return Some(sbbf.check(bytes.as_slice()));
                }
                if let Some(dec) = storage.as_decimal_opt() {
                    let v = Self::decimal_to_i128(dec.decimal_value()?)?;
                    let bytes = Self::encode_be_decimal(v, type_len)?;
                    return Some(sbbf.check(bytes.as_slice()));
                }
                None
            }
            PhysicalType::INT96 => None,
        }
    }

    fn scalar_to_parquet_i32(scalar: &Scalar, col_descr: &ColumnDescriptor) -> Option<i32> {
        if let Some(dec) = scalar.as_decimal_opt() {
            let v = Self::decimal_to_i128(dec.decimal_value()?)?;
            return i32::try_from(v).ok();
        }
        let is_unsigned = matches!(
            col_descr.logical_type_ref(),
            Some(LogicalType::Integer(int_ty)) if !int_ty.is_signed
        );
        let pval = scalar.as_primitive_opt()?.pvalue()?;
        if is_unsigned {
            // Reinterpret unsigned bits (`u32 -> i32`) so `>= i32::MAX as u32` probes SBBF cleanly!
            let u: u32 = match pval {
                PValue::U8(v) => u32::from(v),
                PValue::U16(v) => u32::from(v),
                PValue::U32(v) => v,
                PValue::U64(v) => u32::try_from(v).ok()?,
                PValue::I8(v) => u32::try_from(v).ok()?,
                PValue::I16(v) => u32::try_from(v).ok()?,
                PValue::I32(v) => u32::try_from(v).ok()?,
                PValue::I64(v) => u32::try_from(v).ok()?,
                _ => return None,
            };
            Some(i32::from_ne_bytes(u.to_ne_bytes()))
        } else {
            match pval {
                PValue::I8(v) => Some(i32::from(v)),
                PValue::I16(v) => Some(i32::from(v)),
                PValue::I32(v) => Some(v),
                PValue::I64(v) => i32::try_from(v).ok(),
                PValue::U8(v) => Some(i32::from(v)),
                PValue::U16(v) => Some(i32::from(v)),
                PValue::U32(v) => i32::try_from(v).ok(),
                PValue::U64(v) => i32::try_from(v).ok(),
                _ => None,
            }
        }
    }

    fn scalar_to_parquet_i64(scalar: &Scalar, col_descr: &ColumnDescriptor) -> Option<i64> {
        if let Some(dec) = scalar.as_decimal_opt() {
            let v = Self::decimal_to_i128(dec.decimal_value()?)?;
            return i64::try_from(v).ok();
        }
        let is_unsigned = matches!(
            col_descr.logical_type_ref(),
            Some(LogicalType::Integer(int_ty)) if !int_ty.is_signed
        );
        let pval = scalar.as_primitive_opt()?.pvalue()?;
        if is_unsigned {
            // Reinterpret unsigned bits (`u64 -> i64`) so upper-half `u64` values probe SBBF cleanly!
            let u: u64 = match pval {
                PValue::U8(v) => u64::from(v),
                PValue::U16(v) => u64::from(v),
                PValue::U32(v) => u64::from(v),
                PValue::U64(v) => v,
                PValue::I8(v) => u64::try_from(v).ok()?,
                PValue::I16(v) => u64::try_from(v).ok()?,
                PValue::I32(v) => u64::try_from(v).ok()?,
                PValue::I64(v) => u64::try_from(v).ok()?,
                _ => return None,
            };
            Some(i64::from_ne_bytes(u.to_ne_bytes()))
        } else {
            match pval {
                PValue::I8(v) => Some(i64::from(v)),
                PValue::I16(v) => Some(i64::from(v)),
                PValue::I32(v) => Some(i64::from(v)),
                PValue::I64(v) => Some(v),
                PValue::U8(v) => Some(i64::from(v)),
                PValue::U16(v) => Some(i64::from(v)),
                PValue::U32(v) => Some(i64::from(v)),
                PValue::U64(v) => i64::try_from(v).ok(),
                _ => None,
            }
        }
    }

    fn decimal_to_i128(dec: DecimalValue) -> Option<i128> {
        match dec {
            DecimalValue::I8(x) => Some(i128::from(x)),
            DecimalValue::I16(x) => Some(i128::from(x)),
            DecimalValue::I32(x) => Some(i128::from(x)),
            DecimalValue::I64(x) => Some(i128::from(x)),
            DecimalValue::I128(x) => Some(x),
            DecimalValue::I256(_) => None,
        }
    }

    fn encode_be_decimal(val: i128, byte_len: usize) -> Option<Vec<u8>> {
        if byte_len == 0 || byte_len > 16 {
            return None;
        }
        let full = val.to_be_bytes();
        let prefix = &full[..16 - byte_len];
        let sign_byte = if val < 0 { 0xFF_u8 } else { 0x00_u8 };
        if prefix.iter().any(|&b| b != sign_byte) {
            return None;
        }
        Some(full[16 - byte_len..].to_vec())
    }

    fn scalar_as_f32(scalar: &Scalar) -> Option<f32> {
        match scalar.as_primitive_opt()?.pvalue()? {
            PValue::F16(v) => Some(v.to_f32()),
            PValue::F32(v) => Some(v),
            _ => None,
        }
    }

    fn scalar_as_f64(scalar: &Scalar) -> Option<f64> {
        match scalar.as_primitive_opt()?.pvalue()? {
            PValue::F16(v) => Some(f64::from(v.to_f32())),
            PValue::F32(v) => Some(f64::from(v)),
            PValue::F64(v) => Some(v),
            _ => None,
        }
    }

    fn extract_single_eq_leaf(expr: &BoundExpression) -> Option<EqClause> {
        if let Some(cmp) = expr.as_opt::<Compare>()
            && cmp.operator() == CompareOperator::Eq
            && expr.children().len() == 2
        {
            let float_order = cmp.compare_mode().float_order();
            for (col_side, lit_side) in [
                (expr.child(0), expr.child(1)),
                (expr.child(1), expr.child(0)),
            ] {
                if FieldMaskOps::pure_field_path(col_side).is_some_and(|fp| fp.parts().len() <= 1)
                    && let Some(col) = FieldMaskOps::top_field_id(col_side)
                    && let Some(lit) = lit_side.as_opt::<Literal>()
                {
                    return Some(EqClause {
                        col,
                        float_order,
                        literals: vec![lit.clone()],
                    });
                }
            }
        }
        let membership = expr
            .as_opt::<ListContains>()
            .filter(|_| expr.children().len() == 2)
            .map(|mode| (*mode, expr.child(0), expr.child(1)))
            .or_else(|| {
                expr.as_opt::<InList>()
                    .filter(|_| expr.children().len() == 2)
                    .map(|mode| (*mode, expr.child(1), expr.child(0)))
            });
        if let Some((compare_mode, list_child, needle_child)) = membership
            && let Some(list_lit) = list_child
                .as_opt::<Literal>()
                .or_else(|| list_child.as_opt::<PreparedSet>().map(|set| set.list()))
            && let Some(list_sc) = list_lit.as_list_opt()
            && let Some(elems) = list_sc.elements()
            && !elems.is_empty()
            && elems.iter().all(|s| !s.is_null())
            && FieldMaskOps::pure_field_path(needle_child).is_some_and(|fp| fp.parts().len() <= 1)
            && let Some(col) = FieldMaskOps::top_field_id(needle_child)
        {
            return Some(EqClause {
                col,
                float_order: compare_mode.float_order(),
                literals: elems,
            });
        }
        None
    }

    fn extract_conjunctive_eq_sets(pred: &BoundExpression, out: &mut Vec<EqClause>) {
        if let Some(clause) = Self::extract_single_eq_leaf(pred) {
            out.push(clause);
            return;
        }
        match pred.as_opt::<Boolean>() {
            Some(BooleanOperator::And) if pred.children().len() == 2 => {
                Self::extract_conjunctive_eq_sets(pred.child(0), out);
                Self::extract_conjunctive_eq_sets(pred.child(1), out);
            }
            Some(BooleanOperator::Or) if pred.children().len() == 2 => {
                if let Some(clause) = Self::extract_same_col_or_eq(pred.child(0), pred.child(1)) {
                    out.push(clause);
                }
            }
            _ => {}
        }
    }

    fn extract_same_col_or_eq(lhs: &BoundExpression, rhs: &BoundExpression) -> Option<EqClause> {
        let mut lits = Vec::new();
        let mut target: Option<(FieldId, FloatOrder)> = None;
        Self::collect_or_leaves(lhs, &mut target, &mut lits)?;
        Self::collect_or_leaves(rhs, &mut target, &mut lits)?;
        let (col, float_order) = target?;
        Some(EqClause {
            col,
            float_order,
            literals: lits,
        })
    }

    fn collect_or_leaves(
        expr: &BoundExpression,
        target: &mut Option<(FieldId, FloatOrder)>,
        lits: &mut Vec<Scalar>,
    ) -> Option<()> {
        if let Some(clause) = Self::extract_single_eq_leaf(expr) {
            match *target {
                None => *target = Some((clause.col, clause.float_order)),
                Some((c, fo)) if c == clause.col && fo == clause.float_order => {}
                Some(_) => return None,
            }
            lits.extend(clause.literals);
            return Some(());
        }
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or) && expr.children().len() == 2 {
            Self::collect_or_leaves(expr.child(0), target, lits)?;
            return Self::collect_or_leaves(expr.child(1), target, lits);
        }
        None
    }
}

#[derive(Clone, Debug)]
struct EqClause {
    col: FieldId,
    float_order: FloatOrder,
    literals: Vec<Scalar>,
}

/// Parses a Thrift Compact `BloomFilterHeader` (`field 1 = numBytes: i32`, fields 2/3/4 = empty
/// nested structs) returning `(header_byte_len, bitset_num_bytes)`.
pub fn parse_bloom_header_bounds(buf: &[u8]) -> Option<(u64, u64)> {
    fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
        let mut val = 0_u64;
        let mut shift = 0_u32;
        loop {
            let b = *buf.get(*pos)?;
            *pos += 1;
            val |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(val);
            }
            shift += 7;
            if shift >= 64 {
                return None;
            }
        }
    }

    fn skip_struct(buf: &[u8], pos: &mut usize) -> Option<()> {
        loop {
            let header = *buf.get(*pos)?;
            *pos += 1;
            if header == 0 {
                return Some(());
            }
            let delta = header >> 4;
            let ty = header & 0x0f;
            if delta == 0 {
                let _ = read_varint(buf, pos)?;
            }
            match ty {
                1 | 2 => {}
                3 => {
                    *pos = pos.checked_add(1)?;
                    if *pos > buf.len() {
                        return None;
                    }
                }
                4..=6 => {
                    let _ = read_varint(buf, pos)?;
                }
                7 => {
                    *pos = pos.checked_add(8)?;
                    if *pos > buf.len() {
                        return None;
                    }
                }
                8 => {
                    let len = usize::try_from(read_varint(buf, pos)?).ok()?;
                    *pos = pos.checked_add(len)?;
                    if *pos > buf.len() {
                        return None;
                    }
                }
                12 => skip_struct(buf, pos)?,
                _ => return None,
            }
        }
    }

    let mut pos = 0usize;
    let mut last_field_id = 0_i16;
    let mut num_bytes: Option<u64> = None;

    loop {
        let header = *buf.get(pos)?;
        pos += 1;
        if header == 0 {
            break;
        }
        let delta = i16::from(header >> 4);
        let ty = header & 0x0f;
        let field_id = if delta == 0 {
            let zz = read_varint(buf, &mut pos)?;
            i16::try_from(((zz >> 1) as i64) ^ -((zz & 1) as i64)).ok()?
        } else {
            last_field_id.checked_add(delta)?
        };
        last_field_id = field_id;
        if field_id == 1 && ty == 5 {
            let zz = read_varint(buf, &mut pos)?;
            let signed = ((zz >> 1) as i64) ^ -((zz & 1) as i64);
            num_bytes = u64::try_from(signed).ok();
        } else if ty == 12 {
            skip_struct(buf, &mut pos)?;
        } else {
            return None;
        }
    }
    Some((pos as u64, num_bytes?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::schema::types::{ColumnPath, Type as SchemaType};
    use scandal::plan::{ScalarCompareMode, ScalarFnExprExt, col, lit};
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::vortex_err;

    #[test]
    fn list_contains_signed_zero_respects_compare_mode_float_order() -> VortexResult<()> {
        let mut sbbf = Sbbf::new_with_ndv_fpp(16, 0.01).map_err(pq_err)?;
        sbbf.insert(&(-0.0_f64));

        let prim_ty = SchemaType::primitive_type_builder("x", PhysicalType::DOUBLE)
            .build()
            .map_err(pq_err)?;
        let col_descr = ColumnDescriptor::new(Arc::new(prim_ty), 0, 0, ColumnPath::from("x"));

        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["x"]),
                vec![DType::Primitive(PType::F64, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let list_sc = Scalar::list(
            Arc::new(DType::Primitive(PType::F64, Nullability::NonNullable)),
            vec![Scalar::from(0.0_f64)],
            Nullability::NonNullable,
        );

        for (fo, expect_hit) in [
            (FloatOrder::Ieee754, true),
            (FloatOrder::ZerosEqual, true),
            (FloatOrder::Canonical, true),
            (FloatOrder::TotalOrder, false),
        ] {
            let mode = ScalarCompareMode::new(fo);
            let lc_expr = ListContains
                .new_expr(mode, [lit(list_sc.clone()), col("x")])
                .bind(&st_dt)?;
            let il_expr = InList
                .new_expr(mode, [col("x"), lit(list_sc.clone())])
                .bind(&st_dt)?;

            for expr in [&lc_expr, &il_expr] {
                let clause = ParquetBloomStore::extract_single_eq_leaf(expr)
                    .ok_or_else(|| vortex_err!("missing membership clause"))?;
                assert_eq!(clause.float_order, fo);
                let res = ParquetBloomStore::probe_scalar(
                    &sbbf,
                    &col_descr,
                    &clause.literals[0],
                    clause.float_order,
                );
                assert_eq!(
                    res,
                    Some(expect_hit),
                    "FloatOrder {fo:?} mismatch on -0.0 vs +0.0"
                );
            }
        }
        Ok(())
    }
}
