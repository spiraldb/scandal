#![allow(
    clippy::panic,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! Prints the layout tree of the named columns: `layout FILE [COLUMN...]`.

use std::fs;
use std::sync::Arc;

use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_file::{DeserializeStep, Footer};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::zoned::Zoned;

fn show(layout: &LayoutRef, footer: &Footer, depth: usize) -> VortexResult<()> {
    let segments: Vec<_> = layout
        .segment_ids()
        .iter()
        .map(|id| footer.segment_map()[**id as usize])
        .collect();
    let segments: Vec<_> = segments
        .iter()
        .map(|s| format!("{}+{} align {}", s.offset, s.length, s.alignment))
        .collect();
    print!(
        "{:depth$}{} {} rows {} {segments:?}",
        "",
        layout.encoding_id(),
        layout.row_count(),
        layout
            .dtype()
            .to_string()
            .chars()
            .take(60)
            .collect::<String>()
    );
    if let Some(zoned) = layout.as_opt::<Zoned>() {
        print!(" {}", zoned.data());
    }
    println!();
    let children = (0..layout.nslots())
        .filter_map(|slot| layout.slot(slot).transpose())
        .collect::<VortexResult<Vec<_>>>()?;
    let shown = if children.len() > 6 {
        3
    } else {
        children.len()
    };
    for child in &children[..shown] {
        show(child, footer, depth + 2)?;
    }
    if shown < children.len() {
        println!("{:1$}... {2} children", "", depth + 2, children.len());
    }
    Ok(())
}

fn main() -> VortexResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let bytes = ByteBuffer::from(fs::read(&args[0])?);
    let len = bytes.len() as u64;
    let mut reader =
        Footer::deserializer(bytes, scandal_next::session::new_scan_session()).with_size(len);
    let DeserializeStep::Done(footer) = reader.deserialize()? else {
        panic!("the whole file is here")
    };
    let root = Arc::clone(footer.layout());
    println!(
        "{} rows, {} segments, statistics {}, {}",
        root.row_count(),
        footer.segment_map().len(),
        footer.statistics().is_some(),
        root.encoding_id()
    );
    let first = footer
        .segment_map()
        .iter()
        .map(|s| s.offset + u64::from(s.length))
        .max()
        .unwrap_or(0);
    println!("metadata after {first}: {} bytes", len - first);
    let fields = root.dtype().as_struct_fields().clone();
    for (i, name) in fields.names().iter().enumerate() {
        if args.len() == 1 || args[1..].iter().any(|arg| arg == name.as_ref()) {
            println!("{name}:");
            if let Some(column) = root.slot(i + 1)? {
                show(&column, &footer, 2)?;
            }
        }
    }
    Ok(())
}
