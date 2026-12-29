//! Compare cold directory scans. Resolve a separate plan only to supply the catalog type.
use std::sync::Arc;

use arrow_array::ArrayRef;
use bytes::Bytes;
use scandal_next::plan::Directory;
use scandal_next::plan::FieldOrdinal;
use scandal_next::scan::Wanted;
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::common::{Open, Rng, concat, resolve, run, same_rows};
use ordered::Counts;

#[path = "seam.rs"]
#[allow(dead_code)]
pub mod ordered;

#[derive(Default, Debug)]
pub struct Totals {
    queries: usize,
    direct_reads: u64,
    direct_bytes: u64,
    reread: u64,
    bridged: u64,
    extra_present: u64,
    extra_ordered: u64,
    leaves: u64,
    batches: usize,
    immediate: Counts,
    shuffled: Counts,
}

impl Totals {
    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the inputs to a single turn explicit."
    )]
    pub fn check(
        &mut self,
        rng: &mut Rng,
        open: Open,
        file: &Bytes,
        filter: &Expression,
        projection: &[usize],
        session: &VortexSession,
        want: &ArrayRef,
    ) {
        let footer = || open(0, file.len() as u64, session);
        let dtype = resolve(&footer(), file, rng, session)
            .unwrap()
            .dtype()
            .clone();
        let plan = Arc::new(Directory::plan(dtype, vec![footer()]));
        let paths = projection.iter().map(|&i| FieldOrdinal(i).into()).collect();
        let mut spans = vec![];
        let (out, stats) = run(
            |s| spans.push(s),
            rng,
            plan,
            std::slice::from_ref(file),
            Some(filter),
            paths,
            Wanted::All,
            session,
        )
        .unwrap();
        spans.sort_by_key(|s| s.offset);
        let mut end = 0_u64;
        for span in spans {
            let next = span.offset + u64::from(span.len);
            self.reread += end.min(next).saturating_sub(span.offset);
            end = end.max(next);
        }
        self.queries += 1;
        self.direct_reads += stats.reads;
        self.direct_bytes += stats.bytes_read;
        self.bridged += stats.bytes_bridged;
        self.leaves += stats.pages_decoded;
        self.batches += out.len();
        let present = concat(out.into_iter().map(|b| b.array).collect(), want, session);
        let equal = |a: &ArrayRef, b: &ArrayRef| a.as_ref() == b.as_ref() || same_rows(a, b);
        assert!(
            equal(&present, want),
            "present engine, query {}",
            self.queries
        );

        for (at_once, total) in [(true, &mut self.immediate), (false, &mut self.shuffled)] {
            let (out, c) =
                ordered::ordered(rng, open, file, Some(filter), projection, session, at_once)
                    .unwrap_or_else(|e| {
                        panic!("query {}, {filter:?}, {projection:?}: {e}", self.queries)
                    });
            if at_once {
                self.extra_present += stats.bytes_read.saturating_sub(c.bytes);
                self.extra_ordered += c.bytes.saturating_sub(stats.bytes_read);
            }
            let got = concat(out, want, session);
            assert!(
                equal(&got, &present) && equal(&got, want),
                "scan query {}, immediate {at_once}",
                self.queries
            );
            *total += c;
        }
    }
}
