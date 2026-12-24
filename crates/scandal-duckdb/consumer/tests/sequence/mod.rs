// SPDX-License-Identifier: Apache-2.0

use futures::future::BoxFuture;
use scandal::RowDomain;
use scandal::format::{ExpansionRequest, FileFormat, OpenedFile};
use scandal::io::{ByteRead, ObjectSpec, ReadTarget};
use scandal::plan::{FieldMask, FieldMaskExt, FieldSource, IoContext, LazyNode, Plan, RowIdLeaf};
use std::sync::Arc;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::{VortexResult, vortex_err};

#[derive(Debug)]
pub struct SequenceFormat(pub u64);

impl FileFormat for SequenceFormat {
    fn name(&self) -> &'static str {
        "sequence"
    }
    fn extension(&self) -> &'static str {
        "seq"
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>> {
        Box::pin(async move {
            let target = ReadTarget::new(io.bind_object(object)?, ByteRead::range(0, 1));
            let buffers = io.fetch([target]).await?;
            let seed = buffers
                .get(&target)
                .ok_or_else(|| vortex_err!("missing seed"))?
                .as_host()[0];
            OpenedFile::reusable(Arc::new(Sequence::new(u64::from(seed) + self.0)))
        })
    }
}

#[derive(Clone, Debug)]
pub struct Sequence {
    pub dtype: DType,
    seed: u64,
}

impl Sequence {
    pub fn new(seed: u64) -> Self {
        let fields = StructFields::new(
            FieldNames::from(["id", "payload", "unused"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable); 3],
        );
        Self {
            dtype: DType::Struct(fields, Nullability::NonNullable),
            seed,
        }
    }

    pub fn physical(&self) -> Arc<Plan> {
        Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(self.clone()),
        })
    }
}

impl LazyNode for Sequence {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn is_reusable_metadata(&self) -> bool {
        true
    }
    fn row_domain(&self) -> RowDomain {
        RowDomain::Estimated(0)
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            assert_ne!(self.seed, u64::MAX, "scan failed");
            Ok(self.physical())
        })
    }
}

impl FieldSource for Sequence {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        masks
            .resolve_struct_indices(&self.dtype)
            .into_iter()
            .map(|index| {
                let base = match index {
                    0 => 0,
                    1 => self.seed,
                    _ => return Err(vortex_err!("unexpected read of unprojected field")),
                };
                Ok((index, RowIdLeaf::new_i64(base, 4).into_plan()))
            })
            .collect()
    }
}
