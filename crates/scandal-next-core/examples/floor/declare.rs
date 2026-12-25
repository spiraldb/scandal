//! Lower the same piece graph that supplies the control and the value oracle.
use std::sync::Arc;

use scandal_next_core::{Cell, Input::{Bytes, Required}, Plan, Selection, Span, Step};
use super::shape::{self, Kind, Shape, mix, read_value, seal, spin};

fn extent(span: shape::Span) -> Span { Span::new(span.object, span.start, span.end) }

fn batch(desc: &Arc<shape::Plan>, pos: u64, dict: &[Cell]) -> Plan {
    let shape = desc.shape;
    let start = pos * shape.rows();
    let end = start + shape.rows();
    let mask = Selection::new([start..start + (shape.rows()/100).max(1)]);
    let mut cells: Vec<Cell> = vec![];
    for (index, piece) in desc.pieces.iter().enumerate() {
        let mut inputs: Vec<_> = piece.inputs.iter().map(|&i| Required(cells[i as usize].clone())).collect();
        if piece.kind == Kind::Batch { inputs.extend(dict.iter().cloned().map(Required)); }
        let graph = desc.clone();
        let cell = Cell::new(inputs, move |args| {
            let p = &graph.pieces[index];
            if let Some(bytes) = p.bytes {
                let span = shape.span(pos, bytes);
                if args.bytes.is_empty() { return Ok(Step::More(vec![extent(span)])); }
                assert_eq!(args.bytes[0].len() as u64, span.end-span.start);
                return Ok(Step::Ready(Arc::new(read_value(span)), 0));
            }
            let mut sum = 0u64;
            for (i, value) in args.values.iter().enumerate() {
                let tag = p.inputs.get(i).map_or_else(|| 1000 + (i-p.inputs.len()) as u64, |&v| v as u64);
                sum = sum.wrapping_add(mix(*value.unwrap().downcast_ref::<u64>().unwrap(), tag));
            }
            let seen = args.bytes.len();
            spin(if seen == 0 { p.cost } else { p.inside[seen-1].1 });
            for (at, &(read, _)) in p.inside.iter().enumerate() {
                let span = shape.span(pos, graph.pieces[read as usize].bytes.unwrap());
                if seen == at { return Ok(Step::More(vec![extent(span)])); }
                assert_eq!(args.bytes[at].len() as u64, span.end-span.start);
                sum = sum.wrapping_add(mix(read_value(span), 2000+at as u64));
            }
            Ok(Step::Ready(Arc::new(seal(sum, index as u64)), 0))
        });
        cells.push(if piece.under != 0 { cell.under(mask.clone()) } else { cell });
    }
    let result = cells.pop().unwrap();
    Plan::batch(end, if shape == Shape::Wide { result.under(mask) } else { result })
}

pub fn tree(desc: Arc<shape::Plan>, lo: u64, hi: u64) -> Plan {
    Plan::lazy(hi*desc.shape.rows(), move || {
        let group = if desc.shape == Shape::Dict { 8 } else { 1 };
        if hi-lo > group {
            let mid = lo + (hi-lo).div_ceil(group)/2*group;
            return Plan::pair(tree(desc.clone(),lo,mid), tree(desc,mid,hi));
        }
        let dict: Vec<_> = desc.cells.chunks_exact(2).map(|pair| {
            let field = pair[1].ordinal;
            let cost = pair[1].cost;
            let span = desc.shape.span(lo/8, pair[0].bytes.unwrap());
            Cell::new([Bytes(extent(span))], move |_| {
                spin(cost);
                Ok(Step::Ready(Arc::new(seal(mix(read_value(span), 2*field), 2*field+1)),0))
            })
        }).collect();
        let batches = (lo..hi).map(|p| batch(&desc,p,&dict)).reduce(Plan::pair).unwrap();
        dict.into_iter().fold(batches, Plan::holding)
    })
}
