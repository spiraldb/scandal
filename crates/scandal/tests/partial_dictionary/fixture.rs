//! Each partition shares its value table but has a different code stream.
//! A known middle zone splits the outstanding LIKE rows into separate runs.

use std::sync::Arc;

use parking_lot::Mutex;
use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{
    BoundExpression, ColMask, DecodeCx, FieldId, FieldMask, FieldMaskOps, FieldSource, IoRequest,
    LeafNode, Plan, ReadBuffers, RowIdLeaf, RowSet, ShareId, ZoneBounds, ZoneSource, and, col, gt,
    like, lit,
};
use vortex_array::arrays::{BoolArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_err};

pub const PARTS: usize = 8;
const ROWS: usize = 4096;
const ZONE: usize = ROWS / 8;
pub const TOTAL: u64 = (PARTS * ROWS) as u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Case {
    Mixed,
    All,
    /// A matching table entry occurs only in the proven zone.
    NoResidualHits,
    /// No table entry matches, so a positive proof would be unsound.
    None,
    NullCodes,
    NullParent,
    Project,
}

impl Case {
    pub fn proven(self) -> u64 {
        if self == Self::None {
            0
        } else {
            (PARTS * ZONE) as u64
        }
    }

    fn label(self, index: usize) -> String {
        let hit = match self {
            Self::None => false,
            Self::All | Self::NullCodes | Self::NullParent => true,
            Self::NoResidualHits => index == 0,
            Self::Mixed | Self::Project => index.is_multiple_of(16),
        };
        let prefix = if hit { "PROMO" } else { "STANDARD" };
        format!("{prefix}-item-{index:06}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    Dict,
    /// Construct plain strings up front. Even a DictArray on the direct
    /// evaluation path can run LIKE on its values instead of decoded rows.
    Plain,
}

#[derive(Default, Debug)]
pub struct Work {
    pub proven: u64,
    pub exact: u64,
    pub matches: u64,
    pub values: u64,
    pub codes: u64,
    pub validity: u64,
    pub plain: u64,
}

#[derive(Debug)]
struct Leaf {
    object: Option<ObjectId>,
    array: ArrayRef,
    trace: Option<Arc<Mutex<Work>>>,
    counter: fn(&mut Work) -> &mut u64,
}

impl LeafNode for Leaf {
    fn row_count(&self) -> u64 {
        self.array.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.array.dtype()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if let Some(object) = self.object {
            for span in rows.to_runs_vec() {
                let len = u32::try_from(span.end - span.start).unwrap_or(u32::MAX);
                out.push(IoRequest::new(
                    ReadTarget::new(object, ByteRead::range(span.start, len)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        _: &mut DecodeCx<'_>,
    ) -> VortexResult<ArrayRef> {
        if self.object.is_some() {
            let mut requests = Vec::new();
            self.reads(rows, &mut requests);
            for req in requests {
                assert!(
                    buffers.satisfies_request(&req),
                    "missing input for {rows:?}"
                );
            }
        }
        if let Some(trace) = &self.trace {
            *(self.counter)(&mut trace.lock()) += rows.len();
        }
        let mask = rows
            .slice_to_mask(0..self.row_count())
            .ok_or_else(|| vortex_err!("empty dictionary fixture decode"))?;
        self.array.filter(mask)
    }
}

#[derive(Debug)]
pub(super) struct Fields {
    pub(super) dtype: DType,
    pub(super) columns: [Arc<Plan>; 2],
    pub(super) validity: Option<Arc<Plan>>,
}

impl FieldSource for Fields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|i| (i, Arc::clone(&self.columns[i])))
            .collect())
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(self.validity.clone())
    }
}

#[derive(Debug)]
pub(super) struct Zones(pub(super) Arc<ZoneFacts>);

impl ZoneSource for Zones {
    fn zone_bounds(&self) -> ZoneBounds {
        self.0.bounds().clone()
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn resident_zone_facts(
        &self,
        _: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        Ok(Some(Arc::clone(&self.0)))
    }
}

pub struct Fixture {
    pub plan: Arc<Plan>,
    pub request: ScanRequest,
    pub trace: Option<Arc<Mutex<Work>>>,
    pub labels: Vec<String>,
    pub expected: Vec<(u64, usize)>,
    pub project: bool,
}

impl Fixture {
    pub fn preselect_ids(&mut self) -> VortexResult<()> {
        let dtype = self.plan.dtype();
        let filter = and(
            gt(col("id"), lit(127_u64)),
            like(col("label"), lit("PROMO%")),
        )
        .bind(dtype)?;
        self.request = ScanRequest::project_columns(
            dtype,
            Some(filter),
            ColMask::from_indices(vec![FieldId(0)]),
        )?;
        self.expected.retain(|&(id, _)| id > 127);
        Ok(())
    }

    pub fn new(
        case: Case,
        cardinality: usize,
        encoding: Encoding,
        diagnostic: bool,
    ) -> VortexResult<Self> {
        Self::build(case, cardinality, encoding, diagnostic, None)
    }

    pub fn build(
        case: Case,
        cardinality: usize,
        encoding: Encoding,
        diagnostic: bool,
        scheduler: Option<&IoScheduler>,
    ) -> VortexResult<Self> {
        let trace = diagnostic.then(|| Arc::new(Mutex::new(Work::default())));
        let leaf = |array: ArrayRef, counter: fn(&mut Work) -> &mut u64| {
            Arc::new(Plan::Leaf(Arc::new(Leaf {
                object: scheduler.map(|io| {
                    io.register(ObjectSpec::new(
                        ObjectIdentity::unique("codes"),
                        1,
                        None,
                        Some(array.len() as u64),
                    ))
                }),
                array,
                trace: trace.clone(),
                counter,
            })))
        };
        let labels: Vec<_> = (0..cardinality).map(|i| case.label(i)).collect();
        let values = leaf(VarBinViewArray::from_iter_str(&labels).into_array(), |w| {
            &mut w.values
        });
        let parent_nulls = case == Case::NullParent;
        let code_nulls = case == Case::NullCodes;
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["id", "label"]),
                vec![
                    RowIdLeaf::new(0, ROWS as u64).dtype().clone(),
                    DType::Utf8(Nullability::from(code_nulls)),
                ],
            ),
            Nullability::from(parent_nulls),
        );
        let mut expected = Vec::new();
        let mut parts = Vec::with_capacity(PARTS);
        for part in 0..PARTS {
            let middle = 1 + part % 6;
            let mut codes = Vec::with_capacity(ROWS);
            let mut valid = Vec::with_capacity(ROWS);
            let base = part * ROWS;
            for i in 0..ROWS {
                let proven = i / ZONE == middle && case != Case::None;
                let index = if proven {
                    0
                } else if case == Case::NoResidualHits {
                    1 + (i + part) % (cardinality - 1)
                } else {
                    (i + part) % cardinality
                };
                let parent_valid = proven || !parent_nulls || i % 7 != 0;
                let code = (proven || !code_nulls || i % 5 != 0).then_some(index);
                if let Some(key) = code
                    && parent_valid
                    && labels[key].starts_with("PROMO")
                {
                    expected.push(((base + i) as u64, key));
                }
                valid.push(parent_valid);
                codes.push(
                    code.map(u16::try_from)
                        .transpose()
                        .map_err(|_| vortex_err!("dictionary code overflow"))?,
                );
            }
            let label = match encoding {
                Encoding::Plain => leaf(
                    VarBinViewArray::from_iter(
                        codes
                            .iter()
                            .map(|c| c.map(|key| labels[usize::from(key)].as_str())),
                        DType::Utf8(Nullability::from(code_nulls)),
                    )
                    .into_array(),
                    |w| &mut w.plain,
                ),
                Encoding::Dict => {
                    let array = if code_nulls {
                        PrimitiveArray::from_option_iter(codes).into_array()
                    } else {
                        PrimitiveArray::from_iter(codes.into_iter().flatten()).into_array()
                    };
                    Arc::new(Plan::dict(
                        leaf(array, |w| &mut w.codes),
                        Arc::clone(&values),
                        false,
                        ShareId(7),
                    ))
                }
            };
            let ids = Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(
                base as u64,
                ROWS as u64,
            ))));
            let validity = parent_nulls.then(|| {
                leaf(BoolArray::from_iter(valid).into_array(), |w| {
                    &mut w.validity
                })
            });
            let data = Arc::new(Plan::Struct {
                row_count: ROWS as u64,
                fields: Arc::new(Fields {
                    dtype: dtype.clone(),
                    columns: [ids, label],
                    validity,
                }),
            });
            let mut stats = vec![None; ROWS / ZONE];
            if case != Case::None {
                let value = Scalar::from(labels[0].as_str());
                stats[middle] = Some(ZoneStats {
                    min: Some(value.clone()),
                    max: Some(value),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                });
            }
            let facts = ZoneFacts::column(
                ZoneBounds::Fixed {
                    rows_per_zone: ZONE as u64,
                    row_count: ROWS as u64,
                },
                col("label").bind(&dtype)?,
                stats,
            )?;
            parts.push(Arc::new(Plan::zoned(
                data,
                Arc::new(Zones(Arc::new(facts))),
            )));
        }
        let filter = like(col("label"), lit("PROMO%")).bind(&dtype)?;
        let project = case == Case::Project;
        let fields = if project {
            vec![FieldId(0), FieldId(1)]
        } else {
            vec![FieldId(0)]
        };
        let request =
            ScanRequest::project_columns(&dtype, Some(filter), ColMask::from_indices(fields))?;
        Ok(Self {
            plan: Plan::from_partitions(dtype, parts),
            request,
            trace,
            labels,
            expected,
            project,
        })
    }
}
