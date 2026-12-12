//! A plan's pieces: the plans it concatenates, nested concatenations flattened, each placed at
//! its first row in the plan's rows. Hosts visit or rewrite a plan piece by piece through these,
//! never matching on how the pieces are concatenated.

use std::sync::Arc;

use vortex_array::dtype::DType;

use super::Plan;

impl Plan {
    /// The concatenation of `children`, of type `dtype`.
    #[must_use]
    pub fn concat(dtype: DType, children: Vec<Arc<Self>>) -> Arc<Self> {
        Arc::new(Self::Concat {
            row_count: children.iter().map(|child| child.row_count()).sum(),
            dtype,
            children,
        })
    }

    /// Visits the plan's pieces in row order, each with its first row in the plan's rows. A plan
    /// that concatenates nothing is its own one piece, at row 0.
    pub fn for_each_piece<E>(
        self: &Arc<Self>,
        mut visit: impl FnMut(&Arc<Self>, u64) -> Result<(), E>,
    ) -> Result<(), E> {
        self.visit_pieces(0, &mut visit)
    }

    /// The plan's pieces in row order.
    #[must_use]
    pub fn pieces(self: &Arc<Self>) -> Vec<Arc<Self>> {
        let mut pieces = Vec::new();
        let _ = self.for_each_piece(|piece, _| {
            pieces.push(Arc::clone(piece));
            Ok::<_, std::convert::Infallible>(())
        });
        pieces
    }

    /// The plan with each piece replaced by `map(piece, first_row)`, its first row in the plan's
    /// rows, concatenated as before. `map` keeps each piece's row count. A concatenation whose
    /// first piece changes type takes the new type.
    pub fn map_pieces<E>(
        self: &Arc<Self>,
        mut map: impl FnMut(Arc<Self>, u64) -> Result<Arc<Self>, E>,
    ) -> Result<Arc<Self>, E> {
        self.map_pieces_from(0, &mut map)
    }

    fn visit_pieces<E, F>(self: &Arc<Self>, first_row: u64, visit: &mut F) -> Result<(), E>
    where
        F: FnMut(&Arc<Self>, u64) -> Result<(), E>,
    {
        let Self::Concat { children, .. } = self.as_ref() else {
            return visit(self, first_row);
        };
        let mut row = first_row;
        for child in children {
            child.visit_pieces(row, visit)?;
            row += child.row_count();
        }
        Ok(())
    }

    fn map_pieces_from<E, F>(self: &Arc<Self>, first_row: u64, map: &mut F) -> Result<Arc<Self>, E>
    where
        F: FnMut(Arc<Self>, u64) -> Result<Arc<Self>, E>,
    {
        let Self::Concat {
            row_count,
            dtype,
            children,
        } = self.as_ref()
        else {
            return map(Arc::clone(self), first_row);
        };
        let mut row = first_row;
        let mut mapped = Vec::with_capacity(children.len());
        for child in children {
            mapped.push(child.map_pieces_from(row, map)?);
            row += child.row_count();
        }
        let dtype = match (children.first(), mapped.first()) {
            (Some(before), Some(after)) if before.dtype() != after.dtype() => after.dtype().clone(),
            _ => dtype.clone(),
        };
        Ok(Arc::new(Self::Concat {
            row_count: *row_count,
            dtype,
            children: mapped,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::Arc;

    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;

    use crate::plan::Plan;
    use crate::plan::combinators::ConstantLeaf;

    fn dtype() -> DType {
        DType::Primitive(PType::I64, Nullability::NonNullable)
    }

    fn rows(n: u64) -> Arc<Plan> {
        ConstantLeaf::new(Scalar::from(0_i64), n).into_plan()
    }

    /// `[[3, 2], 0, [4]]`: pieces flatten nested concatenations, each at its first row.
    fn nested() -> Arc<Plan> {
        Plan::concat(
            dtype(),
            vec![
                Plan::concat(dtype(), vec![rows(3), rows(2)]),
                rows(0),
                Plan::concat(dtype(), vec![rows(4)]),
            ],
        )
    }

    #[test]
    fn pieces_flatten_nested_concatenations_at_their_rows() -> Result<(), Infallible> {
        let mut seen = Vec::new();
        nested().for_each_piece(|piece, first_row| {
            seen.push((first_row, piece.row_count()));
            Ok::<_, Infallible>(())
        })?;
        assert_eq!(seen, [(0, 3), (3, 2), (5, 0), (5, 4)]);
        // A plan that concatenates nothing is its own piece.
        assert_eq!(rows(7).pieces().len(), 1);
        Ok(())
    }

    #[test]
    fn mapped_pieces_keep_their_rows_and_take_their_new_type() -> Result<(), Infallible> {
        // Every piece becomes the same rows of another type, given at its first row.
        let mut given = Vec::new();
        let mapped = nested().map_pieces(|piece, first_row| {
            given.push(first_row);
            Ok::<_, Infallible>(
                ConstantLeaf::new(Scalar::from(0_u8), piece.row_count()).into_plan(),
            )
        })?;
        assert_eq!(given, [0, 3, 5, 5]);

        let mut seen = Vec::new();
        mapped.for_each_piece(|piece, first_row| {
            seen.push((first_row, piece.row_count()));
            Ok::<_, Infallible>(())
        })?;
        assert_eq!(seen, [(0, 3), (3, 2), (5, 0), (5, 4)]);
        assert_eq!(
            (mapped.row_count(), mapped.dtype()),
            (9, &DType::Primitive(PType::U8, Nullability::NonNullable))
        );
        Ok(())
    }
}
