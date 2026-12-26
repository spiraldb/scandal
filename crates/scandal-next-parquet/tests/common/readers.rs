//! Compare cold directory scans. Resolve a separate plan only to supply the catalog type.
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;

use arrow_array::ArrayRef;
use bytes::Bytes;
use scandal::plan::FieldOrdinal;
use scandal_next::plan::{Directory, Need, Shape};
use scandal_next::scan::Wanted;
use scandal_next::seam::Placed;
use scandal_next::seam::core::serial::Counts;
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::common::{Open, Rng, concat, resolve, same_rows, run};

#[path = "seam.rs"]
pub mod serial;

#[derive(Default, Debug)]
pub struct Totals {
    queries: usize,
    present_reads: u64,
    present_bytes: u64,
    reread: u64,
    bridged: u64,
    extra_present: u64,
    extra_serial: u64,
    leaves: u64,
    batches: usize,
    immediate: Counts,
    shuffled: Counts,
}

impl Totals {
    pub fn check(
        &mut self, rng: &mut Rng, open: Open, file: &Bytes, filter: &Expression, projection: &[usize],
        session: &VortexSession, want: &ArrayRef,
    ) {
        let footer = || open(0, file.len() as u64, session);
        let dtype = resolve(&footer(), file, rng, session).unwrap().dtype().clone();
        let plan = Arc::new(Directory::plan(dtype, vec![footer()]));
        let paths = projection.iter().map(|&i| FieldOrdinal(i).into()).collect();
        let mut spans = vec![];
        let (out, stats) = run(
            |s| spans.push(s), rng, plan, std::slice::from_ref(file), Some(filter), paths, Wanted::All, session,
        ).unwrap();
        spans.sort_by_key(|s| s.offset);
        let mut end = 0_u64;
        for span in spans {
            let next = span.offset + u64::from(span.len);
            self.reread += end.min(next).saturating_sub(span.offset);
            end = end.max(next);
        }
        self.queries += 1;
        self.present_reads += stats.reads;
        self.present_bytes += stats.bytes_read;
        self.bridged += stats.bytes_bridged;
        self.leaves += stats.leaves_opened;
        self.batches += out.len();
        let present = concat(out.into_iter().map(|b| b.array).collect(), want, session);
        let equal = |a: &ArrayRef, b: &ArrayRef| a.as_ref() == b.as_ref() || same_rows(a, b);
        assert!(equal(&present, want), "present engine, query {}", self.queries);

        for (at_once, total) in [(true, &mut self.immediate), (false, &mut self.shuffled)] {
            let (out, c) = serial::ordered(rng, open, file, Some(filter), projection, session, at_once)
                .unwrap_or_else(|e| panic!("query {}, {filter:?}, {projection:?}: {e}", self.queries));
            if at_once {
                self.extra_present += stats.bytes_read.saturating_sub(c.bytes);
                self.extra_serial += c.bytes.saturating_sub(stats.bytes_read);
            }
            let got = concat(out, want, session);
            assert!(equal(&got, &present) && equal(&got, want), "serial query {}, immediate {at_once}", self.queries);
            total.reads += c.reads;
            total.bytes += c.bytes;
            total.recipes += c.recipes;
            total.regions += c.regions;
            total.asked += c.asked;
            total.laid += c.laid;
            total.hits += c.hits;
        }
    }
}

// Capture declarations as well as boundaries. Equal decoded rows would miss a permutation
// of the held cells. Walk even the fields the random projection leaves out.
fn describe<const R: bool>(node: Placed<R>, file: &Bytes, session: &VortexSession, out: &mut String) {
    let plan = &node.plan;
    write!(out, "{:?} {} {} {} ", node.own(), node.start, plan.rows(), plan.dtype()).unwrap();
    fn needs<const R: bool>(node: &Placed<R>, inputs: &[Need], out: &mut String) {
        for need in inputs {
            match need {
                Need::Bytes(span) => writeln!(out, "{span:?}").unwrap(),
                Need::Value(cell) => {
                    writeln!(out, "{:?}", node.declared(cell).unwrap().0).unwrap();
                    needs(node, cell.inputs(), out);
                }
            }
        }
    }
    match plan.shape() {
        Shape::Concat { row_ends, .. } => {
            writeln!(out, "concat {row_ends:?}").unwrap();
            for i in 0..row_ends.len() { describe(node.piece(i).unwrap(), file, session, out) }
        }
        Shape::Struct { .. } => {
            out.push_str("struct\n");
            for i in 0..plan.dtype().as_struct_fields().nfields() { describe(node.field(i).unwrap(), file, session, out) }
        }
        Shape::Validity { .. } => {
            out.push_str("validity\n");
            let (child, valid) = node.nullable().unwrap();
            describe(child, file, session, out);
            describe(valid, file, session, out);
        }
        Shape::List { .. } => {
            out.push_str("list\n");
            let (offsets, elements, sizes) = node.list().unwrap();
            describe(offsets, file, session, out);
            describe(elements, file, session, out);
            if let Some(sizes) = sizes { describe(sizes, file, session, out) }
        }
        Shape::Deletes { .. } => {
            out.push_str("deletes\n");
            describe(node.kept().unwrap(), file, session, out);
            describe(node.deleted().unwrap(), file, session, out);
        }
        Shape::Dict { .. } => {
            out.push_str("dict\n");
            let (codes, values) = node.dictionary().unwrap();
            describe(codes, file, session, out);
            describe(values, file, session, out);
        }
        Shape::Leaf(leaf) => {
            out.push_str("leaf ");
            needs(&node, leaf.inputs(), out);
            out.push('\n');
        }
        Shape::Unopened(cell) => {
            writeln!(out, "open {:?}", node.declared(&cell.erase()).unwrap().0).unwrap();
            needs(&node, cell.erase().inputs(), out);
            let child = resolve(cell, file, &mut Rng(0), session).unwrap();
            describe(node.opened(child).unwrap(), file, session, out);
        }
        Shape::Packed(cell) => {
            writeln!(out, "packed {:?}", node.declared(&cell.erase()).unwrap().0).unwrap();
            needs(&node, cell.erase().inputs(), out);
            let child = resolve(cell, file, &mut Rng(0), session).unwrap();
            // Only columns can be packed.
            let child: scandal_next::plan::Value = child;
            describe(node.opened(child.downcast().unwrap()).unwrap(), file, session, out);
        }
    }
}

pub fn tree(open: Open, session: &VortexSession, make: impl FnOnce() -> Bytes) {
    let child = std::env::var_os("SCANDAL_TREE_CHILD").is_some();
    let file = if child {
        let mut data = vec![];
        std::io::stdin().read_to_end(&mut data).unwrap();
        Bytes::from(data)
    } else { make() };
    let root = resolve(&open(0, file.len() as u64, session), &file, &mut Rng(0), session).unwrap();
    let mut description = String::new();
    describe(Placed::root(b"file", root, &[]), &file, session, &mut description);
    if child {
        println!("BEGIN_TREE\n{description}END_TREE");
        return;
    }
    let mut process = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", std::thread::current().name().unwrap(), "--nocapture"])
        .env("SCANDAL_TREE_CHILD", "1").stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    process.stdin.take().unwrap().write_all(&file).unwrap();
    let output = process.wait_with_output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let other = stdout.split_once("BEGIN_TREE\n").unwrap().1.split_once("END_TREE").unwrap().0;
    assert_eq!(description.lines().count(), other.lines().count());
    for (a, b) in description.lines().zip(other.lines()) { assert_eq!(a, b); }
}
