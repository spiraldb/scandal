//! Decide which whole physical zones can contribute aggregate partials.

use vortex_array::expr::BoundExpression;
use vortex_mask::Mask;

use crate::compile::blueprint::ResidualConjuncts;
use crate::plan::{AggRequest, Emit, IndexEvidence, ZoneMask};

pub(in crate::scan) enum ZoneFold<'a> {
    Skip,
    /// Eligible aggregate scan, but no live zone has a complete proof.
    AggregateFallback,
    Aggregate(ZoneMask),
    Group {
        key_expr: &'a BoundExpression,
        aggs: &'a [AggRequest],
        live_mask: ZoneMask,
    },
}

impl<'a> ZoneFold<'a> {
    pub(in crate::scan) fn choose(
        emit: &'a Emit,
        ordered: bool,
        preserves_physical_rows: impl FnOnce() -> bool,
        indexes: &[IndexEvidence],
        live: &[bool],
        residuals: ResidualConjuncts<'_>,
        satisfied: &[Option<Mask>],
    ) -> Self {
        let group = match emit {
            Emit::Aggregate(_) => None,
            Emit::GroupBy { keys, aggs } if keys.len() == 1 && !keys[0].dtype().is_float() => {
                Some((&keys[0], aggs.as_slice()))
            }
            _ => return Self::Skip,
        };
        // Even an exact index can select only part of a physical zone.
        if indexes
            .iter()
            .any(|ev| !matches!(ev, IndexEvidence::Unknown))
            || !preserves_physical_rows()
        {
            return Self::Skip;
        }

        let mut live_mask = ZoneMask {
            live: live.to_vec(),
        };
        for idx in residuals.remaining() {
            let Some(proof) = satisfied.get(idx).and_then(Option::as_ref) else {
                live_mask.live.fill(false);
                break;
            };
            for (z, eligible) in live_mask.live.iter_mut().enumerate() {
                *eligible = *eligible && z < proof.len() && proof.value(z);
            }
        }

        let any = live_mask.live.contains(&true);
        match group {
            None if any => Self::Aggregate(live_mask),
            None => Self::AggregateFallback,
            // Ordered output cannot interleave folded groups and decoded rows.
            Some(_) if !any || (ordered && live_mask.live != live) => Self::Skip,
            Some((key_expr, aggs)) => Self::Group {
                key_expr,
                aggs,
                live_mask,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::VortexResult;
    use vortex_mask::Mask;

    use super::ZoneFold;
    use crate::compile::Blueprint;
    use crate::plan::{AggRequest, Emit, IndexEvidence, RowSet, lit, lt, root};

    #[test]
    fn partial_proofs_require_whole_zones_and_allow_unordered_groups() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let filter = lt(root(), lit(10_i32)).bind(&dtype)?;
        let bp = Blueprint::compile_aggregates(Some(filter), vec![AggRequest::row_count()]);
        let group = Emit::GroupBy {
            keys: vec![root().bind(&dtype)?],
            aggs: vec![],
        };
        let choose = |emit, ordered, index| {
            ZoneFold::choose(
                emit,
                ordered,
                || true,
                &[index],
                &[true, true],
                bp.residuals(&[]),
                &[Some(Mask::from_iter([true, false]))],
            )
        };
        assert!(matches!(
            choose(&bp.emit, true, IndexEvidence::Unknown),
            ZoneFold::Aggregate(mask) if mask.live == [true, false]
        ));
        assert!(matches!(
            choose(&group, false, IndexEvidence::Unknown),
            ZoneFold::Group { live_mask, .. } if live_mask.live == [true, false]
        ));
        assert!(matches!(
            choose(&group, true, IndexEvidence::Unknown),
            ZoneFold::Skip
        ));
        let candidates = IndexEvidence::Candidates(RowSet::from_range(1..3));
        assert!(matches!(
            choose(&bp.emit, false, candidates),
            ZoneFold::Skip
        ));
        Ok(())
    }
}
