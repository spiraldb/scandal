use super::{
    Case, Contract, Control, Direction, Layout, Lookup, Materialization, Predicate, Row, Schedule,
    VERSION,
};

/// Separate SplitMix streams for the four independent sets of choices.
pub struct Choices(u64);

impl Choices {
    pub fn schedule(seed: u64) -> Self {
        Self(seed ^ 0x6e6f_7469_6679)
    }

    pub fn pick(&mut self, count: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut n = self.0;
        n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((n ^ (n >> 31)) % count as u64).expect("bounded choice")
    }

    fn cuts(&mut self, n: usize, cap: usize) -> Vec<usize> {
        let mut cuts: Vec<_> = (1..n).collect();
        let k = self.pick(1 + cap.min(cuts.len()));
        for i in 0..k {
            cuts.swap(i, i + self.pick(n - 1 - i));
        }
        cuts.truncate(k);
        cuts.sort_unstable();
        cuts
    }
}

pub fn case(seed: u64) -> Case {
    let mut data = Choices(seed ^ 0x6461_7461);
    let mut layout = Choices(seed ^ 0x6375_7473);
    let mut query = Choices(seed ^ 0x0077_6865_7265);
    let mut schedule = Choices::schedule(seed);
    let n = [
        0,
        1,
        2,
        7,
        31,
        32,
        63,
        64,
        65,
        128,
        255,
        256,
        data.pick(257),
    ][data.pick(13)];
    let shape = data.pick(4);
    let mut rows: Vec<_> = (0..n)
        .map(|i| {
            let score = match shape {
                0 => 2,
                1 => i % 7,
                _ => i,
            };
            Row {
                score: (data.pick(6) != 0).then_some(i32::try_from(score).expect("small score")),
                payload: (data.pick(5) != 0)
                    .then(|| i32::try_from(data.pick(11)).expect("payload") - 5),
            }
        })
        .collect();
    if shape == 3 {
        for i in (1..n).rev() {
            rows.swap(i, data.pick(i + 1));
        }
    }
    let end = i32::try_from(n).expect("bounded rows");
    let x = [0, 1, 2, 4, end / 2, end - 1, end + 1][query.pick(7)];
    let predicate = match query.pick(8) {
        0 => Predicate::IsNull,
        1 => Predicate::Or(Box::new(Predicate::IsNull), Box::new(Predicate::Less(x))),
        2 => Predicate::And(
            Box::new(Predicate::AtLeast(1)),
            Box::new(Predicate::Less(x)),
        ),
        3 => Predicate::AtLeast(x),
        _ => Predicate::Less(x),
    };
    let deletes = (0..n).filter(|_| data.pick(9) == 0).collect();
    let limit = [None, None, None, Some(0), Some(1), Some(n / 2), Some(n + 1)][query.pick(7)];
    Case {
        version: VERSION,
        seed,
        rows,
        deletes,
        predicate,
        ordinal: query.pick(3) != 0,
        direction: [Direction::Forward, Direction::Reverse, Direction::Unordered][query.pick(3)],
        limit,
        layout: Layout {
            partitions: layout.cuts(n, 7),
            scores: layout.cuts(n, 9),
            payloads: layout.cuts(n, 9),
            zones: layout.cuts(n, 15),
            evidence: layout.pick(2) == 1,
            lookup: Default::default(),
            dictionary: layout.pick(3) == 0,
            merge: [0, 128, 65536][layout.pick(3)],
            materialization: [
                Materialization::Adaptive,
                Materialization::Eager,
                Materialization::Late,
            ][layout.pick(3)],
        },
        workers: 1 + schedule.pick(4),
        reads: 1 + schedule.pick(5),
        schedule: Schedule {
            random_steps: 1 + schedule.pick(80),
            newest_first: schedule.pick(2) == 1,
            handoff: schedule.pick(3) == 0,
            late_registration: schedule.pick(4) == 0,
            offload: schedule.pick(2) == 1,
            tighten: None,
        },
        contract: Contract::Success,
        control: Control::Clean,
    }
}

pub fn variants(c: &Case) -> Vec<(&'static str, Case)> {
    let mut reference = c.clone();
    reference.layout = Layout::default();
    reference.schedule = Schedule::default();
    reference.workers = 1;
    reference.reads = 1;
    let mut neighbor = c.clone();
    let change = match c.seed % 7 {
        0 => {
            neighbor.layout.evidence = !c.layout.evidence;
            "evidence"
        }
        1 => {
            neighbor.layout.dictionary = !c.layout.dictionary;
            "dictionary"
        }
        2 => {
            neighbor.layout.merge = if c.layout.merge == 0 { 65536 } else { 0 };
            "coalescing"
        }
        3 => {
            neighbor.schedule.handoff = !c.schedule.handoff;
            "handoff"
        }
        5 => {
            neighbor.schedule.offload = !c.schedule.offload;
            "offload"
        }
        4 if c.rows.len() > 1 => {
            neighbor.layout.partitions = if c.layout.partitions.is_empty() {
                vec![1]
            } else {
                vec![]
            };
            "partitions"
        }
        _ => {
            neighbor.layout.materialization = match c.layout.materialization {
                Materialization::Eager => Materialization::Late,
                _ => Materialization::Eager,
            };
            "materialization"
        }
    };
    let mut cases = vec![
        ("reference", reference),
        (change, neighbor),
        ("generated", c.clone()),
    ];
    if matches!(c.predicate, Predicate::Less(_)) && c.seed.is_multiple_of(3) {
        let mut indexed = c.clone();
        indexed.layout.lookup = match (c.seed / 3) % 3 {
            0 => Lookup::Decline,
            1 => Lookup::Candidates,
            _ => Lookup::Exact,
        };
        cases.push(("lookup", indexed));
    }
    // Force a physical input, even for an originally empty answer due to
    // pruning, LIMIT or deletes. Cancellation is a separate partial contract.
    if c.seed.is_multiple_of(8) && !c.rows.is_empty() {
        let mut cancel = c.clone();
        cancel.limit = None;
        cancel.deletes.clear();
        cancel.layout.evidence = false;
        if c.seed.is_multiple_of(16) {
            let mut dynamic = cancel.clone();
            dynamic.ordinal = true;
            dynamic.schedule.tighten =
                Some(u32::try_from(c.rows.len().div_ceil(2)).expect("bounded rows"));
            cases.push(("tighten", dynamic));
        }
        cancel.contract = Contract::CancelAfterIssue;
        cases.push(("cancel", cancel));
    }
    cases
}
