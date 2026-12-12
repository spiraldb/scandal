//! Sans-IO Parquet Split-Block Bloom Filter (`Sbbf` / `SbbfPushDecoder`) integration.
//!
//! Fetches and caches per-column-chunk Bloom filters lazily via `scandal::io::IoScheduler` (`IoCx`),
//! handling both 1-RTT (`bloom_filter_length` present) and 2-RTT (`bloom_filter_length` omitted)
//! `SbbfPushDecoder` state machines, and evaluates equality (`Eq` / `Or`-of-`Eq`) predicates
//! directly over Vortex `Scalar`s (zero Arrow intermediate arrays!), including unsigned `u32`/`u64`
//! bit-reinterpretation (`#151`) and IEEE-754 signed-zero (`±0.0`) dual probing (`R6`).

use std::sync::Arc;

use parking_lot::RwLock;
use parquet::DecodeResult;
use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::bloom_filter::{Sbbf, SbbfPushDecoder};
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::ColumnDescriptor;
use rustc_hash::FxHashMap;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, PValue, Scalar};
use vortex_error::VortexResult;

use scandal::compile::{CompiledConjunct, MembershipClause};
use scandal::io::{ObjectId, Priority};
use scandal::plan::{FloatOrder, IoCx};

use crate::metadata::{ParquetRangeSlicer, ParquetSchemaMap, pq_err};

mod evidence;

pub use evidence::ParquetBloomIndex;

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

    /// The footer whose bloom filters this store reads.
    #[must_use]
    pub fn metadata(&self) -> &Arc<ParquetMetaData> {
        &self.metadata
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
            .column_chunk(row_group_idx, leaf_idx)
            .map_err(pq_err)?;

        let Some(mut decoder) = SbbfPushDecoder::try_new(col_meta).map_err(pq_err)? else {
            self.cache.write().insert(key, None);
            return Ok(None);
        };

        let sbbf = loop {
            match decoder.try_decode().map_err(pq_err)? {
                DecodeResult::Data(filter) => break Arc::new(filter),
                DecodeResult::NeedsData(ranges) => {
                    let scheduler = Arc::clone(io.scheduler());
                    let bufs = ParquetRangeSlicer::fetch_ranges(
                        self.object_id,
                        &ranges,
                        Priority::Demand,
                        &scheduler,
                        io.session_mut(),
                        None,
                    )
                    .await?;
                    decoder.push_ranges(ranges, bufs).map_err(pq_err)?;
                }
                DecodeResult::Finished => {
                    self.cache.write().insert(key, None);
                    return Ok(None);
                }
            }
        };

        let mut guard = self.cache.write();
        let entry = guard.entry(key).or_insert_with(|| Some(Arc::clone(&sbbf)));
        Ok(entry.clone())
    }

    /// Costing and probing must agree on the same non-repeated physical leaf.
    fn probe_leaf(&self, schema: &ParquetSchemaMap, clause: &MembershipClause) -> Option<usize> {
        let field = clause.resolve_column(schema.vortex_dtype())?;
        let leaves = schema.leaf_range(field)?;
        let descriptor = self.metadata.file_metadata().schema_descr();
        (leaves.len() == 1 && descriptor.column(leaves.start).max_rep_level() == 0)
            .then_some(leaves.start)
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
        let candidates = MembershipClause::extract_all(pred);
        if candidates.is_empty() {
            return Ok(false);
        }

        let parquet_schema = self.metadata.file_metadata().schema_descr();

        for eq_clause in candidates {
            let Some(leaf_idx) = self.probe_leaf(schema_map, &eq_clause) else {
                continue;
            };
            let col_descr = parquet_schema.column(leaf_idx);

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
}

#[cfg(test)]
mod tests;
