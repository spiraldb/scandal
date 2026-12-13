//! [`OrcFormat`] implements [`scandal::format::FileFormat`] for the private single-stripe
//! `SCORC001` fixture. It cannot read Apache ORC files.
//!
//! Its building blocks are `OrcStripeLayout`, `OrcBlockCache`, `OrcRowIndexZoneSource` and
//! `OrcGroup`.

pub mod block_cache;
pub mod footer;
pub mod format;
pub mod orc_group;
pub mod stats;
#[cfg(any(test, feature = "test-support"))]
pub mod writer;

pub use block_cache::{OrcBlockCache, OrcBlockKey};
pub use footer::OrcStripeLayout;
pub use format::{OrcColumn, OrcColumnKind, OrcFile, OrcFormat};
pub use orc_group::OrcGroup;
pub use stats::{ORC_ROW_INDEX_STRIDE, OrcRowIndexZoneSource};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use futures::FutureExt;
    use vortex_array::aggregate_fn::fns::null_count::NullCount;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_buffer::ByteBuffer;
    use vortex_error::{VortexResult, vortex_err};

    use scandal::compile::{EvidenceEvaluator, ZoneStats};
    use scandal::io::{
        CoalesceConfig, FetchPriority, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
        ReadBatchBuilder,
    };
    use scandal::plan::{
        AggRequest, CompareOperator, FieldId, FloatOrder, NodeIo, ScalarCompareMode, ZoneBounds,
        ZoneSelection, ZoneSource, bound,
    };

    use super::{OrcBlockCache, OrcBlockKey, OrcGroup, OrcRowIndexZoneSource, OrcStripeLayout};

    #[test]
    fn s7_orc_1rtt_coalesced_stripe_footer_and_index_streams() {
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("s3://bucket/part-0.orc"),
            192,
            Some(CoalesceConfig::object_store()),
            None,
        ));
        let scope = sched.scope();
        let mut session = scope.session();

        let stripe = OrcStripeLayout {
            object: obj,
            index_offset: 1024,
            index_len: 4096,
            footer_offset: 8192,
            footer_len: 2048,
        };
        let mut reqs = Vec::new();
        stripe.emit_1rtt_metadata_reads(&mut reqs);
        let mut builder = ReadBatchBuilder::with_capacity(reqs.len());
        for r in reqs {
            builder.add_fetch(r.target);
        }
        let _batch = scope.submit_batch(&mut session, builder, FetchPriority::Pioneer);

        let mut phys = Vec::new();
        sched.take_reads(16, &mut phys);
        // Must coalesce IndexStreams + StripeFooter into 1 PhysicalRead!
        assert_eq!(phys.len(), 1);
    }

    #[test]
    fn s7_orc_misaligned_compression_block_span_and_detached_cache_hit() -> VortexResult<()> {
        let (off, len) = OrcBlockCache::compression_block_span(100_003, 256 * 1024);
        assert_eq!(off, 100_003);
        assert_eq!(len, 256 * 1024 + 3);

        let cache = Arc::new(OrcBlockCache::new());
        let key = OrcBlockKey {
            object: ObjectId(1),
            stream_id: 2,
            block_off: off,
        };
        let parent_raw = vec![0xAB_u8; 64 * 1024];
        let parent_buf = BufferHandle::new_host(ByteBuffer::from(Bytes::from(parent_raw)));
        let parent_start = parent_buf.as_host().as_ptr() as usize;
        let parent_range = parent_start..(parent_start + parent_buf.len());
        cache.insert_slice(key, &parent_buf, 100..200);
        let cached = cache
            .get(&key)
            .ok_or_else(|| vortex_err!("missing cached block"))?;
        let cached_ptr = cached.as_host().as_ptr() as usize;
        assert!(!parent_range.contains(&cached_ptr));
        assert_eq!(OrcGroup::stride_for_row(25_000), 2);
        let _grp = OrcGroup::new(
            30_000,
            DType::Primitive(PType::I32, Nullability::NonNullable),
            cache,
        );
        Ok(())
    }

    #[test]
    fn sparse_row_counts_use_physical_strides_including_short_tail() -> VortexResult<()> {
        let source = OrcRowIndexZoneSource::new(30_017, 10_000, Vec::new());
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = NodeIo::new(&scope, &mut session);
        let zones = ZoneSelection::from_iter([false, true, false, true]);
        let counts = source
            .eval_aggregate(&AggRequest::row_count(), &zones, &mut io)
            .now_or_never()
            .ok_or_else(|| vortex_err!("row counts should be resident"))??;
        assert_eq!(counts, vec![Some(10_000_u64.into()), Some(17_u64.into())]);
        Ok(())
    }

    #[test]
    fn s7_orc_row_index_10k_stride_pruning() -> VortexResult<()> {
        let z0 = ZoneStats {
            min: Some(1.0_f64.into()),
            max: Some(5.0_f64.into()),
            null_count: Some(0),
            nan_count: None,
            is_exact: true,
        };
        let zs = OrcRowIndexZoneSource::new(20_000, 10_000, vec![z0.clone(), z0]);
        let widened_min = zs
            .stats(0)
            .and_then(|s| s.min.as_ref())
            .ok_or_else(|| vortex_err!("missing min"))?;
        assert_eq!(widened_min, &1.0_f64.into());
        let z_zero = OrcRowIndexZoneSource::new(
            10_000,
            10_000,
            vec![ZoneStats {
                min: Some(0.0_f64.into()),
                max: Some(5.0_f64.into()),
                null_count: Some(0),
                nan_count: None,
                is_exact: true,
            }],
        );
        let zero_min = z_zero
            .stats(0)
            .and_then(|s| s.min.as_ref())
            .ok_or_else(|| vortex_err!("missing zero min"))?;
        let min_f = f64::try_from(zero_min)?;
        assert!(min_f == 0.0 && min_f.is_sign_negative());
        assert_eq!(
            zs.zone_bounds(),
            ZoneBounds::Fixed {
                rows_per_zone: 10_000,
                row_count: 20_000
            }
        );
        let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);
        let pred = bound::compare_with_mode(
            CompareOperator::Eq,
            ScalarCompareMode::new(FloatOrder::Ieee754),
            bound::root(f64_dt),
            bound::lit(0.0_f64),
        );
        let falsify = EvidenceEvaluator::compile_falsify(&pred)
            .ok_or_else(|| vortex_err!("missing falsify proof"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut io_sess = scope.session();
        let mut node_io = NodeIo::new(&scope, &mut io_sess);
        let table = DType::struct_(
            [("other", DType::Primitive(PType::F64, Nullability::Nullable))],
            Nullability::NonNullable,
        );
        let unrelated = AggRequest::top_field(&table, FieldId(0), NullCount.bind(EmptyOptions))?;
        let selected = ZoneSelection::from_iter([false, true]);
        let answer = zs
            .eval_aggregate(&unrelated, &selected, &mut node_io)
            .now_or_never()
            .ok_or_else(|| vortex_err!("resident statistics"))??;
        assert_eq!(answer, [None]);
        let mut exec_ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mask = EvidenceEvaluator::eval_proof_now(
            &falsify,
            &zs,
            &zs.zone_bounds(),
            &mut node_io,
            &mut exec_ctx,
        )
        .ok_or_else(|| vortex_err!("expected ready proof"))??;
        assert!(mask.value(0) && mask.value(1));
        Ok(())
    }

    #[test]
    fn orc_row_index_rejects_nan_bounds_and_sets_non_float_zero_nan_count() -> VortexResult<()> {
        let zs = OrcRowIndexZoneSource::new(
            30_000,
            10_000,
            vec![
                ZoneStats {
                    min: Some(1.0_f64.into()),
                    max: Some(f64::NAN.into()),
                    null_count: Some(0),
                    nan_count: None,
                    is_exact: true,
                },
                ZoneStats {
                    min: Some(f32::NAN.into()),
                    max: Some(10.0_f32.into()),
                    null_count: Some(0),
                    nan_count: None,
                    is_exact: true,
                },
                ZoneStats {
                    min: Some(42_i64.into()),
                    max: Some(42_i64.into()),
                    null_count: Some(0),
                    nan_count: None,
                    is_exact: true,
                },
            ],
        );

        let st0 = zs
            .stats(0)
            .ok_or_else(|| vortex_err!("missing zone 0 stats"))?;
        assert_eq!(st0.min, None);
        assert_eq!(st0.max, None);
        assert!(!st0.is_exact);

        let st1 = zs
            .stats(1)
            .ok_or_else(|| vortex_err!("missing zone 1 stats"))?;
        assert_eq!(st1.min, None);
        assert_eq!(st1.max, None);
        assert!(!st1.is_exact);

        let st2 = zs
            .stats(2)
            .ok_or_else(|| vortex_err!("missing zone 2 stats"))?;
        assert_eq!(st2.nan_count, Some(0));
        assert!(st2.is_exact_constant());

        // Ensure a zone with NaN bounds is NEVER falsely pruned by `col < 10.0`.
        let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);
        let pred = bound::compare_with_mode(
            CompareOperator::Lt,
            ScalarCompareMode::new(FloatOrder::Ieee754),
            bound::root(f64_dt),
            bound::lit(0.5_f64),
        );
        let falsify = EvidenceEvaluator::compile_falsify(&pred)
            .ok_or_else(|| vortex_err!("missing falsify proof"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut io_sess = scope.session();
        let mut node_io = NodeIo::new(&scope, &mut io_sess);
        let mut exec_ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mask = EvidenceEvaluator::eval_proof_now(
            &falsify,
            &zs,
            &zs.zone_bounds(),
            &mut node_io,
            &mut exec_ctx,
        )
        .ok_or_else(|| vortex_err!("expected ready proof"))??;
        assert!(
            !mask.value(0),
            "zone with suppressed NaN bound must not be falsely pruned"
        );
        Ok(())
    }
}
