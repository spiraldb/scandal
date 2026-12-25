//! Model only. A step is atomic, and Rc represents identity across steps.
use std::cell::Cell;
use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::rc::Rc;

#[derive(Default)]
struct Slot {
    page: usize,
    built: Cell<bool>,
    opened: Cell<bool>,
}

#[derive(Clone, Default)]
struct Edges {
    left: Option<Rc<Slot>>,
    right: Option<Rc<Slot>>,
}

impl Edges {
    fn find(&self, page: usize) -> Option<&Rc<Slot>> {
        [&self.left, &self.right].into_iter().flatten().find(|s| s.page == page)
    }

    fn get(&self, page: usize) -> Rc<Slot> {
        self.find(page).cloned()
            .unwrap_or_else(|| Rc::new(Slot { page, ..Slot::default() }))
    }
}

type Pending = BTreeMap<usize, Edges>;

// One field of one occurrence. Only a nonempty walk publishes bounds.
fn resolve(pending: &mut Pending, id: usize, first: usize, last: usize) -> Edges {
    let inherited = pending.remove(&id).unwrap();
    let left = inherited.get(first);
    let right = if first == last { left.clone() } else { inherited.get(last) };
    // Upper and lower bounds are both nondecreasing in parent order.
    // A tighter bound here also shields all walks farther away.
    for (_, other) in pending.range_mut(..id).rev() {
        if other.right.as_ref().is_some_and(|s| s.page <= first) {
            break;
        }
        other.right = Some(left.clone());
    }
    for (_, other) in pending.range_mut(id..) {
        if other.left.as_ref().is_some_and(|s| s.page >= last) {
            break;
        }
        other.left = Some(right.clone());
    }
    Edges { left: Some(left), right: Some(right) }
}

#[test]
fn outer_batches_meet_before_the_middle_resolves() {
    // Offsets [0,1,1,2], page [0,2). The middle walk can still disappear.
    let mut pending: Pending = (0..3).map(|i| (i, Edges::default())).collect();
    let later = resolve(&mut pending, 2, 0, 0).get(0);
    let head = resolve(&mut pending, 0, 0, 0).get(0);
    assert!(Rc::ptr_eq(&later, &head));
}

struct Layout {
    // Each offsets array is itself a paged field, followed by two payload fields.
    offsets: Vec<Vec<usize>>,
    widths: Vec<usize>,
}

type Page = (usize, usize);

impl Layout {
    // Independent oracle. Enumerate individual rows, including both endpoints
    // of each selected list, even if empty. No cuts or ranges in child space.
    fn oracle(&self, selected: &[Range<usize>]) -> Vec<Page> {
        let mut rows: Vec<_> = selected.iter().cloned().flatten().collect();
        let mut pages = Vec::new();
        for (field, &width) in self.widths.iter().enumerate() {
            if let Some(offsets) = self.offsets.get(field) {
                for &r in &rows {
                    pages.push((field, r / width));
                    pages.push((field, (r + 1) / width));
                }
                rows = rows.iter().flat_map(|&r| offsets[r]..offsets[r + 1]).collect();
            } else {
                pages.extend(rows.iter().map(|r| (field, r / width)));
            }
            pages.dedup();
        }
        pages
    }
}

// Observation only. The sharing algorithm cannot consult any of these sets.
#[derive(Default)]
struct Trace {
    built: HashSet<Page>,
    opened: HashSet<Page>,
    needed: HashSet<Page>,
    peak_records: usize,
    peak_handles: usize,
    peak_slots: usize,
}

struct Walk {
    id: usize,
    rows: Vec<Range<usize>>,
    field: usize,
    runs: Vec<Range<usize>>,
    edges: Edges,
    turns: usize,
    consumed: usize,
    cancel_after: usize,
    expected: Vec<Page>,
}

impl Walk {
    fn new(id: usize, rows: Vec<Range<usize>>, cancel_after: usize, layout: &Layout) -> Self {
        let mut expected = layout.oracle(&rows);
        expected.truncate(cancel_after);
        Self {
            id, rows, field: 0, runs: Vec::new(), edges: Edges::default(),
            turns: 0, consumed: 0, cancel_after, expected,
        }
    }

    // One worker turn. True retires this batch. No action on another walk is
    // needed even between construction and open of a shared page.
    fn step(&mut self, layout: &Layout, pending: &mut [Pending], trace: &mut Trace) -> bool {
        // One resolution per field, at most two turns per page, then retirement.
        self.turns += 1;
        assert!(self.turns <= layout.widths.len() + 2 * self.expected.len() + 1);
        let f = self.field;
        if self.rows.is_empty() || f == pending.len() || self.consumed == self.cancel_after {
            assert_eq!(self.consumed, self.expected.len());
            for field in pending {
                field.remove(&self.id);
            }
            return true;
        }
        if self.runs.is_empty() {
            let width = layout.widths[f];
            let endpoint = usize::from(f < layout.offsets.len());
            let mut end = 0;
            for r in &self.rows {
                let start = end.max(r.start / width);
                end = (r.end + endpoint).div_ceil(width);
                if start < end {
                    self.runs.push(start..end);
                }
            }
            self.runs.reverse();
            let first = self.runs.last().unwrap().start;
            let last = self.runs[0].end - 1;
            self.edges = resolve(&mut pending[f], self.id, first, last);
            return false;
        }

        let run = self.runs.last_mut().unwrap();
        let key = (f, run.start);
        if let Some(slot) = self.edges.find(run.start) {
            if !slot.built.replace(true) {
                assert!(trace.built.insert(key), "rebuilt {key:?}");
                return false;
            }
            if !slot.opened.replace(true) {
                assert!(trace.opened.insert(key), "reopened {key:?}");
            }
        } else {
            // A strictly interior page has no slot.
            assert!(trace.built.insert(key));
            assert!(trace.opened.insert(key));
        }
        assert_eq!(self.expected.get(self.consumed), Some(&key));
        self.consumed += 1;
        run.start += 1;
        if run.start == run.end {
            self.runs.pop();
        }
        if self.runs.is_empty() {
            self.edges = Edges::default();
            if let Some(offsets) = layout.offsets.get(f) {
                self.rows = self.rows.iter().map(|r| offsets[r.start]..offsets[r.end])
                    .filter(|r| !r.is_empty()).collect();
            }
            self.field += 1;
        }
        false
    }
}

impl Trace {
    fn measure(&mut self, pending: &[Pending], live: &[Walk], suffix: bool) {
        let records: usize = pending.iter().map(Pending::len).sum();
        let bound = (live.len() + usize::from(suffix)) * pending.len();
        assert!(records <= bound);
        let mut handles = 0;
        let mut slots = HashSet::new();
        for edges in pending.iter().flat_map(|p| p.values()).chain(live.iter().map(|w| &w.edges)) {
            for slot in [&edges.left, &edges.right].into_iter().flatten() {
                handles += 1;
                slots.insert(Rc::as_ptr(slot));
            }
        }
        assert!(handles <= 2 * bound);
        self.peak_records = self.peak_records.max(records);
        self.peak_handles = self.peak_handles.max(handles);
        self.peak_slots = self.peak_slots.max(slots.len());
    }
}

struct Rng(u64);

impl Rng {
    fn pick(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 as usize) % n
    }
}

// A single pending suffix stands for all cuts not made yet. Splitting it
// copies its bounds. Retired batches have no entry, even out of order.
fn check(layout: &Layout, batches: impl Iterator<Item = Walk>, window: usize, seed: u64) -> Trace {
    let mut trace = Trace::default();
    let mut pending: Vec<Pending> = layout.widths.iter()
        .map(|_| BTreeMap::from([(usize::MAX, Edges::default())])).collect();
    let mut live = Vec::new();
    let mut batches = batches.peekable();
    let mut rng = Rng(seed);
    let mut drain_head = false;
    loop {
        while live.len() < window && let Some(w) = batches.next() {
            for p in &mut pending {
                p.insert(w.id, p[&usize::MAX].clone());
            }
            trace.needed.extend(&w.expected);
            live.push(w);
        }
        let suffix = batches.peek().is_some();
        if !suffix {
            for p in &mut pending {
                p.remove(&usize::MAX);
            }
        }
        trace.measure(&pending, &live, suffix);
        if live.is_empty() {
            break;
        }

        loop {
            // Four workers take interleaved steps. Occasionally freeze all
            // later walks until the head retires. Seed zero runs in reverse.
            let i = if seed == 0 {
                live.len() - 1
            } else if drain_head || rng.pick(97) == 0 {
                drain_head = true;
                0
            } else {
                let workers = live.len().min(4);
                let worker = rng.pick(workers);
                worker + workers * rng.pick((live.len() - worker).div_ceil(workers))
            };
            let w = &mut live[i];
            let resolving = w.runs.is_empty();
            if w.step(layout, &mut pending, &mut trace) {
                live.remove(i);
                drain_head = false;
                break;
            }
            if resolving || w.runs.is_empty() {
                trace.measure(&pending, &live, suffix);
            }
        }
    }
    assert_eq!(trace.built, trace.needed);
    assert_eq!(trace.opened, trace.needed);
    trace
}

#[test]
fn random_cuts() {
    for depth in 1..=2 {
        for seed in 1..=10_000 {
            let mut rng = Rng(seed);
            let n = 1 + rng.pick(96);
            let mut rows = n;
            let mut offsets = Vec::new();
            let mut widths = Vec::new();
            for _ in 0..depth {
                let mut map = vec![0];
                for _ in 0..rows {
                    let len = match rng.pick(32) {
                        0 => 64,
                        1..=20 => 0,
                        _ => 1 + rng.pick(5),
                    };
                    map.push(map.last().unwrap() + len);
                }
                rows = *map.last().unwrap();
                offsets.push(map);
                widths.push(1 + rng.pick(23));
            }
            widths.extend([1 + rng.pick(11), 12 + rng.pick(91)]);
            let layout = Layout { offsets, widths };
            let mut start = 0;
            let mut batches = Vec::new();
            while start < n {
                let end = n.min(start + 1 + rng.pick(12));
                let keep = rng.pick(11);
                let rows = (start..end).filter(|_| rng.pick(10) < keep).map(|i| i..i + 1).collect();
                let cancel = match rng.pick(8) {
                    0 => 0,
                    1 => 1 + rng.pick(16),
                    _ => usize::MAX,
                };
                batches.push(Walk::new(start, rows, cancel, &layout));
                start = end;
            }
            check(&layout, batches.into_iter(), 2 + rng.pick(16), seed);
        }
    }
}

#[test]
fn head_opens_while_builder_is_paused() {
    let layout = Layout { offsets: vec![vec![0, 1, 2]], widths: vec![3, 2, 4] };
    let mut pending: Vec<Pending> = (0..3)
        .map(|_| (0..2).map(|i| (i, Edges::default())).collect()).collect();
    let mut trace = Trace::default();
    let mut head = Walk::new(0, vec![0..1], usize::MAX, &layout);
    let mut later = Walk::new(1, vec![1..2], 2, &layout);
    // Resolve, build and open offsets, then resolve and build the first payload.
    for _ in 0..5 {
        assert!(!later.step(&layout, &mut pending, &mut trace));
    }
    assert!(trace.built.contains(&(1, 0)) && !trace.opened.contains(&(1, 0)));
    while !head.step(&layout, &mut pending, &mut trace) {}
    assert!(trace.opened.contains(&(1, 0)));
    assert!(!later.step(&layout, &mut pending, &mut trace));
    assert!(later.step(&layout, &mut pending, &mut trace));
}

#[test]
fn many_cuts_one_page_and_disjoint_pages() {
    for depth in 1..=2 {
        let mut layout = Layout {
            offsets: vec![(0..=128).collect(); depth],
            widths: vec![7; depth],
        };
        layout.widths.extend([128, 1]);
        let batches = (0..128).map(|i| {
            Walk::new(i, vec![i..i + 1], if i % 2 == 0 { usize::MAX } else { 0 }, &layout)
        });
        let trace = check(&layout, batches, 128, 0);
        assert_eq!(trace.opened.iter().filter(|p| p.0 == depth).count(), 1);
        assert_eq!(trace.opened.iter().filter(|p| p.0 == depth + 1).count(), 64);
        layout.widths.fill(1);
        layout.widths[depth] = 2;
        let disjoint = (0..128).step_by(2).map(|i| Walk::new(i, vec![i..i + 1], usize::MAX, &layout));
        assert_eq!(check(&layout, disjoint, 8, 73).opened.len(), 64 * (2 * depth + 2));
    }
}

#[test]
fn single_huge_list() {
    let layout = Layout { offsets: vec![vec![0, 0, 1_000_000, 1_000_000]], widths: vec![2, 37, 99] };
    let batches = (0..3).map(|i| Walk::new(i, vec![i..i + 1], usize::MAX, &layout));
    let trace = check(&layout, batches, 3, 17);
    assert_eq!(trace.opened.len(), 2 + 1_000_000_usize.div_ceil(37) + 1_000_000_usize.div_ceil(99));
}

#[test]
fn ten_times_the_parents_and_cuts() {
    for depth in 1..=2 {
        let peaks = [100_000, 1_000_000].map(|n| {
            // 999 repeated offsets between jumps, across many parent cuts.
            let mut offsets = vec![(0..=n).map(|i| i / 1000 * 1000).collect()];
            if depth == 2 {
                offsets.push((0..=n).collect());
            }
            let mut widths = vec![64; depth];
            widths.extend([37, 101]);
            let layout = Layout { offsets, widths };
            let batches = |alternate: bool| (0..n).step_by(250).map(move |i| {
                let cancel = if alternate && i % 500 == 0 { 0 } else { usize::MAX };
                (i, cancel)
            });
            let walk = |(i, cancel)| Walk::new(i, vec![i..i + 250], cancel, &layout);
            let t = check(&layout, batches(false).map(walk), 8, 0);
            let peaks = (t.peak_records, t.peak_handles, t.peak_slots);
            eprintln!("depth {depth}, {n} parents, {} pages, peaks {peaks:?}", t.opened.len());
            let mixed = check(&layout, batches(true).map(walk), 8, 91);
            eprintln!("mixed: {} pages, peaks {:?}", mixed.opened.len(),
                (mixed.peak_records, mixed.peak_handles, mixed.peak_slots));
            peaks
        });
        assert_eq!(peaks[0], peaks[1]);
    }
}
