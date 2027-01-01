use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use scandal::fields::Path as FieldPath;
use scandal::format::{Cardinality, Formats, Options, TableFormat};
use scandal::lookup::{Entry, Host, Parser, Value};
use scandal::plan::{Cell, FieldOrdinal, Span};
use scandal::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use scandal::seam::load;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::table::Mini;

struct LocalHost {
    session: VortexSession,
    reads: RefCell<BTreeMap<String, (usize, u64)>>,
}

impl LocalHost {
    fn new(session: VortexSession) -> Self {
        Self {
            session,
            reads: RefCell::new(BTreeMap::new()),
        }
    }

    fn record(&self, path: &str, bytes: u64) {
        let name = Path::new(path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(path)
            .to_owned();
        let mut reads = self.reads.borrow_mut();
        let entry = reads.entry(name).or_default();
        entry.0 += 1;
        entry.1 += bytes;
    }
}

impl Host for LocalHost {
    type Metadata = ();

    fn list(&self, path: &str) -> VortexResult<Vec<Entry>> {
        std::fs::read_dir(path)?
            .map(|e| {
                let entry = e?;
                let meta = entry.metadata()?;
                Ok(Entry {
                    path: entry.path().to_string_lossy().into_owned(),
                    size: Some(meta.len()),
                    ..Default::default()
                })
            })
            .collect()
    }

    fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>> {
        Ok(paths
            .iter()
            .map(|p| std::fs::metadata(p).ok().map(|m| m.len()))
            .collect())
    }

    fn whole(&self, path: String, parse: Parser) -> VortexResult<(Arc<Value>, ())> {
        let bytes = std::fs::read(&path)?;
        self.record(&path, bytes.len() as u64);
        let cell = parse(bytes.len() as u64, LinkEstimate::LOCAL_DISK)?;
        let value = load(&cell, &self.session, |_| Ok(ByteBuffer::copy_from(&bytes)))?;
        Ok((value, ()))
    }

    fn read(
        &self,
        paths: Vec<String>,
        cell: Cell<Value>,
        _immutable: bool,
    ) -> VortexResult<(Arc<Value>, ())> {
        let value = load(&cell, &self.session, |span| {
            let path = &paths[span.object as usize];
            let bytes = pread(path, span)?;
            self.record(path, bytes.len() as u64);
            Ok(bytes)
        })?;
        Ok((value, ()))
    }
}

fn pread(path: &str, span: Span) -> VortexResult<ByteBuffer> {
    let mut file = File::open(path)?;
    let mut buf = vec![0u8; span.len as usize];
    file.seek(SeekFrom::Start(span.offset))?;
    file.read_exact(&mut buf)?;
    Ok(buf.into())
}

pub struct Answer {
    pub count: Option<Cardinality>,
    reads: BTreeMap<String, (usize, u64)>,
    pub rows: Vec<String>,
    pub positions: Vec<u64>,
}

pub fn scan(dir: &Path, filter: Option<Expression>) -> VortexResult<Answer> {
    let formats = Formats::new().file(scandal_parquet::Parquet).table(Mini);
    formats.validate()?;
    let session = scandal::session::new_scan_session();
    let host = LocalHost::new(session.clone());
    let at = dir.to_str().ok_or_else(|| vortex_err!("non-UTF-8 path"))?;
    let (table, _) = Mini
        .open(
            at,
            &Options::default(),
            &formats,
            &session,
            LinkEstimate::LOCAL_DISK,
        )?
        .run(&host)?;

    let bound = filter.map(|f| f.bind(table.dtype())).transpose()?;
    let (plan, _) = table.plan(bound.as_ref())?.run(&host)?;
    let paths = plan.table_paths()?;
    let nfields = plan.dtype().as_struct_fields().nfields();
    let query = Query {
        rows: None,
        filter: bound,
        emit: FieldPath::project(
            plan.dtype(),
            (0..nfields).map(|i| FieldOrdinal(i).into()).collect(),
        )?,
        ordered: true,
        wanted: Wanted::All,
    };

    let scan = Scan::open(Arc::clone(&plan), query, Config::new(session.clone()))?;
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(session);
    let mut rows = Vec::new();
    let mut positions = Vec::new();
    loop {
        match worker.step(|| 0)? {
            Progress::Idle => {
                while let Some(read) = scan.next_read(0) {
                    let span = read.span();
                    let path = &paths[span.object as usize];
                    let res = pread(path, span);
                    if let Ok(ref buf) = res {
                        host.record(path, buf.len() as u64);
                    }
                    read.complete(0, res);
                }
            }
            Progress::Output(batch) => {
                positions.extend(batch.positions());
                let array = batch.array.execute::<StructArray>(&mut ctx)?;
                for r in 0..array.len() {
                    let mut cols = Vec::with_capacity(nfields);
                    for c in 0..nfields {
                        let s = array.unmasked_field(c).execute_scalar(r, &mut ctx)?;
                        cols.push(format!("{s}"));
                    }
                    rows.push(cols.join(", "));
                }
            }
            Progress::Continue => {}
            Progress::Done => break,
        }
    }

    Ok(Answer {
        count: table.count(),
        reads: host.reads.into_inner(),
        rows,
        positions,
    })
}

impl Answer {
    pub fn files(&self) -> Vec<&str> {
        self.reads.keys().map(String::as_str).collect()
    }

    pub fn print(&self) {
        println!("reported count: {:?}", self.count);
        for (file, (count, bytes)) in &self.reads {
            println!("read {file}: {count} read(s), {bytes} bytes");
        }
        self.print_rows();
    }

    pub fn print_rows(&self) {
        for row in &self.rows {
            println!("  ({row})");
        }
    }
}
