//! Lists in a page. Pages count rows. The offsets are a column like any other, and the elements are
//! rows of their own, known once the offsets of the selected rows are.
use super::*;
use super::pages::Arrived;
use scandal_next_list::{Mapping,boundaries};
use vortex_array::{Canonical,ExecutionCtx,IntoArray};
use vortex_array::arrays::{BoolArray,ConstantArray,ListArray,PrimitiveArray,StructArray};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType,Field,FieldMask,Nullability::NonNullable,PType};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_error::vortex_err;

/// What is wanted below a field, of what is wanted here. Nothing is wanted without a mask.
fn below(wanted:&[FieldMask],field:&Field) -> Vec<FieldMask> {
    wanted.iter().filter_map(|mask| match mask {
        FieldMask::All => Some(FieldMask::All),
        FieldMask::Exact(path) | FieldMask::Prefix(path) => match path.parts().split_first() {
            None => Some(FieldMask::All),
            Some((first,rest)) => (first==field).then(|| if rest.is_empty() { FieldMask::All } else { FieldMask::Exact(rest.to_vec().into()) }),
        },
    }).collect()
}

/// Stands for values that no expression looks at, so that types stay whole.
fn unread(dtype:&DType,rows:u64) -> ArrayRef {
    ConstantArray::new(Scalar::default_value(dtype),rows as usize).into_array()
}

fn numbers(array:ArrayRef,ctx:&mut ExecutionCtx) -> VortexResult<PrimitiveArray> {
    array.cast(DType::Primitive(PType::U64,NonNullable))?.execute(ctx)
}

impl Arrived<'_> {
    pub(super) fn fields(&self,plan:&ColumnPlan,base:u64,rows:&RowSet,wanted:&[FieldMask],ctx:&mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
        let schema = plan.dtype().as_struct_fields();
        let count = rows.intersect(&RowSet::from_range(base..base+plan.rows())).len();
        let mut fields = vec![];
        for (i,name) in schema.names().iter().enumerate() {
            let wanted = below(wanted,&Field::Name(name.clone()));
            fields.push(if wanted.is_empty() { Some(unread(&schema.field_by_index(i).unwrap(),count)) }
                else { self.chunk(&*plan.field(i)?,base,rows,&wanted,ctx)? });
        }
        let Some(fields) = fields.into_iter().collect::<Option<Vec<_>>>() else { return Ok(None) };
        Ok(Some(StructArray::try_new(schema.names().clone(),fields,count as usize,Validity::NonNullable)?.into_array()))
    }

    /// The flags hide what the offsets of a null list say.
    pub(super) fn lists(&self,plan:&ColumnPlan,valid:Option<&ColumnPlan>,base:u64,rows:&RowSet,wanted:&[FieldMask],ctx:&mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
        let Shape::List { offsets,elements,sizes } = plan.shape() else { unreachable!() };
        let own = rows.intersect(&RowSet::from_range(base..base+plan.rows())).shifted_back(base);
        let at = if sizes.is_some() { own.clone() } else { boundaries(&own).map_err(|e|vortex_err!("offsets: {e:?}"))? };
        let whole = &[FieldMask::All][..];
        let flags = valid.map(|v|self.chunk(v,base,rows,whole,ctx)).transpose()?;
        let starts = self.chunk(offsets,0,&at,whole,ctx)?;
        let lengths = sizes.as_ref().map(|s|self.chunk(s,0,&own,whole,ctx)).transpose()?;
        let (Some(starts),false,false) = (starts,matches!(flags,Some(None)),matches!(lengths,Some(None))) else { return Ok(None) };
        let flags = flags.flatten().map(|f|VortexResult::Ok(f.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?.iter().collect::<Vec<_>>())).transpose()?;
        let starts = numbers(starts,ctx)?;
        let lengths = lengths.flatten().map(|l|numbers(l,ctx)).transpose()?;
        let mapping = match &lengths {
            Some(sizes) => Mapping::Views { offsets:starts.as_slice::<u64>(),sizes:sizes.as_slice::<u64>() },
            None => Mapping::Offsets(starts.as_slice::<u64>()),
        };
        let map = mapping.resolve_packed(&own,flags.as_deref(),elements.rows()).map_err(|e|vortex_err!("invalid selected lists: {e:?}"))?;
        let inner = below(wanted,&Field::ElementType);
        let values = if inner.is_empty() { Some(unread(elements.dtype(),map.rows().len())) } else { self.chunk(elements,0,map.rows(),&inner,ctx)? };
        let Some(mut values) = values else { return Ok(None) };
        let ends = map.new_offsets().map_err(|e|vortex_err!("list lengths: {e:?}"))?;
        // Views can stand in any order and overlap.
        if map.lists().zip(&ends).any(|(list,&end)|list.elements().start!=end && !list.elements().is_empty()) {
            values = values.take(PrimitiveArray::from_iter(map.lists().flat_map(|l|l.elements())).into_array())?;
        }
        let validity = flags.map_or(Validity::NonNullable,|f|Validity::Array(BoolArray::from_iter(f).into_array()));
        Ok(Some(ListArray::try_new(values,PrimitiveArray::from_iter(ends).into_array(),validity,ctx)?.into_array()))
    }
}

pub(super) fn empty(dtype:&DType) -> ArrayRef { Canonical::empty(dtype).into_array() }

impl crate::query::BoundQuery {
    /// What the tests and the output read of a column. The length of a list and whether it is null
    /// come without its elements.
    pub(super) fn wanted(&self,column:usize) -> Vec<FieldMask> {
        let field = &self.columns[column];
        if !field.dtype.is_list() || self.deletes && column+1==self.columns.len() { return vec![FieldMask::All] }
        let exprs = self.conditions.iter().map(|c|c.expr()).chain(self.expression());
        exprs.flat_map(|expr|field.wanted_by(expr)).collect()
    }
}
