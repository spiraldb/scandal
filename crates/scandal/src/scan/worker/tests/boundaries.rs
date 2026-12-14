use super::*;
use crate::plan::MetadataRequest;
use crate::plan::PartitionSequence;
use crate::scan::SubtreeRanking;

fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    )
}

fn tracked(values: &[i64]) -> (Arc<Plan>, Arc<AtomicUsize>) {
    let (column, _, decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter(values.iter().copied()).into_array());
    let plan = Plan::Struct {
        row_count: values.len() as u64,
        fields: Arc::new(VecFieldSource {
            dtype: schema(),
            cols: vec![column],
        }),
    };
    (Arc::new(plan), decodes)
}

fn drain(input: Arc<Plan>, order: SubtreeRanking) -> VortexResult<Vec<i64>> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(input.dtype()));
    let scan =
        Scan::builder_with_scheduler(input, request, scheduler.clone(), ScanOrder::Unordered)?
            .with_subtree_ranking(order.with_min_zone_rows(1))
            .start();
    drain_scan_i64(&scan, &scheduler)
}

#[derive(Debug)]
struct Unranked {
    equal: bool,
}

impl ZoneSource for Unranked {
    fn zone_ranking_hints(
        &self,
        _: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.equal
            .then(|| vec![Some(Scalar::from(7_i64)); zones.len()])
    }

    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 8,
        }
    }
}

#[test]
fn deleting_first_row_does_not_fragment_unranked_terminal_decode() -> VortexResult<()> {
    let values = [0, 1, 2, 3, 4, 5, 6, 7];
    for (skip, equal) in [(0, false), (1, false), (0, true), (1, true)] {
        let (data, decodes) = tracked(&values);
        let zoned = Arc::new(Plan::Zoned {
            data,
            zones: Arc::new(Unranked { equal }),
        });
        let input = if skip == 1 {
            Arc::new(Plan::Deleted {
                data: zoned,
                deletes: Arc::new(StaticDeleteSource(RowSet::from_indices(vec![0]))),
            })
        } else {
            zoned
        };
        let order = SubtreeRanking::descending(col("x").bind(input.dtype())?);
        assert_eq!(drain(input, order)?, values[skip..]);
        assert_eq!(decodes.load(Ordering::Relaxed), 1, "skip={skip}");
    }
    Ok(())
}

// Physical children are four rows each. Zone 1 straddles children 0 and 1,
// zone 2 spans children 1 and 2, and child 2 is entirely deleted.
const VALUES: [i64; 16] = [0, 1, 2, 3, 4, -5, -6, -7, -8, 9, 10, 11, 12, 13, 14, 15];

#[derive(Debug)]
struct Children {
    dtype: DType,
    materialized: Mutex<Vec<usize>>,
}

impl PartitionRowIndex for Children {
    fn row_count(&self) -> u64 {
        VALUES.len() as u64
    }

    fn partition_row_range(&self, i: usize) -> Range<u64> {
        let start = i as u64 * 4;
        start..start + 4
    }
}

impl PartitionSource for Children {
    fn partition_count(&self) -> usize {
        VALUES.len() / 4
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn may_need_expansion_permit(&self) -> bool {
        false
    }

    fn partition_plan(&self, i: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.materialized.lock().push(i);
        Ok(tracked(&VALUES[i * 4..i * 4 + 4]).0)
    }
}

#[derive(Debug)]
struct RaggedHints {
    descending: bool,
    requested: Mutex<Vec<usize>>,
}

impl ZoneSource for RaggedHints {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Ragged(vec![0..2, 2..5, 5..9, 9..11, 11..14, 14..16].into())
    }

    fn zone_ranking_hints(
        &self,
        _: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.requested.lock().extend_from_slice(zones);
        let bounds = if self.descending {
            [1_i64, 4, -5, 10, 13, 15]
        } else {
            [0_i64, 2, -8, 9, 11, 14]
        };
        Some(
            zones
                .iter()
                .map(|&z| Some(Scalar::from(bounds[z])))
                .collect(),
        )
    }
}

#[test]
fn ragged_hints_rank_selected_children_without_splitting_them() -> VortexResult<()> {
    for (descending, zones_first) in [(false, false), (false, true), (true, false), (true, true)] {
        let source = Arc::new(Children {
            dtype: schema(),
            materialized: Mutex::default(),
        });
        let hints = Arc::new(RaggedHints {
            descending,
            requested: Mutex::default(),
        });
        let data = Arc::new(Plan::Concat(PartitionSequence::OnDemand(source.clone())));
        let zone = |data| {
            Arc::new(Plan::Zoned {
                data,
                zones: hints.clone(),
            })
        };
        let delete = |data| {
            Arc::new(Plan::Deleted {
                data,
                deletes: Arc::new(StaticDeleteSource(RowSet::from_indices(vec![
                    1, 6, 8, 9, 10, 11, 13, 15,
                ]))),
            })
        };
        let input = if zones_first {
            zone(delete(data))
        } else {
            delete(zone(data))
        };
        let key = col("x").bind(input.dtype())?;
        let order = if descending {
            SubtreeRanking::descending(key)
        } else {
            SubtreeRanking::ascending(key)
        };
        let mut rows = drain(input, order)?;
        let mut materialized = source.materialized.lock();
        assert_eq!(materialized[0], if descending { 3 } else { 1 });
        materialized.sort_unstable();
        assert_eq!(*materialized, [0, 1, 3]);
        assert_eq!(*hints.requested.lock(), [0, 1, 2, 4, 5]);
        rows.sort_unstable();
        assert_eq!(rows, [-7, -5, 0, 2, 3, 4, 12, 14]);
    }
    Ok(())
}

#[derive(Debug)]
struct ColdZones;
impl ZoneSource for ColdZones {
    fn zone_bounds(&self) -> ZoneBounds {
        panic!("scoring a sibling forced zone discovery")
    }
}

#[test]
fn cold_zoned_child_remains_unopened_when_a_known_sibling_satisfies_limit() -> VortexResult<()> {
    let cold = Arc::new(Plan::Zoned {
        data: tracked(&[0]).0,
        zones: Arc::new(ColdZones),
    });
    let hot = Arc::new(Plan::Zoned {
        data: tracked(&[1]).0,
        zones: Arc::new(LeadingHint),
    });
    let input = Plan::try_from_partitions(schema(), vec![cold, hot])?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::builder_with_scheduler(
        input,
        ScanRequest::new(None, crate::plan::Emit::project_all(&schema())),
        scheduler.clone(),
        ScanOrder::Unordered,
    )?
    .with_subtree_ranking(SubtreeRanking::descending(col("x").bind(&schema())?))
    .with_row_limit(1)
    .start();
    assert_eq!(drain_scan_i64(&scan, &scheduler)?, [1]);
    Ok(())
}

#[derive(Debug)]
struct LeadingHint;
impl ZoneSource for LeadingHint {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 1,
        }
    }
    fn zone_ranking_hints(
        &self,
        _: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        Some(
            zones
                .iter()
                .map(|&z| (z == 0).then(|| Scalar::from(1_i64)))
                .collect(),
        )
    }
}

#[derive(Debug)]
struct GappedRanks;

impl ZoneSource for GappedRanks {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 3 * SubtreeRanking::WINDOW as u64,
        }
    }
    fn zone_ranking_hints(
        &self,
        _: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        Some(
            zones
                .iter()
                .map(|&z| (z / SubtreeRanking::WINDOW != 1).then(|| Scalar::from(z as i64)))
                .collect(),
        )
    }
}

#[test]
fn a_window_of_unknown_scores_keeps_later_ranking_opportunities() -> VortexResult<()> {
    let window = SubtreeRanking::WINDOW;
    let mut expected: Vec<_> = (0..3 * window as i64).collect();
    let input = Arc::new(Plan::Zoned {
        data: tracked(&expected).0,
        zones: Arc::new(GappedRanks),
    });
    expected[..window].reverse();
    expected[2 * window..].reverse();
    let order = SubtreeRanking::descending(col("x").bind(&schema())?);
    assert_eq!(drain(input, order)?, expected);
    Ok(())
}
