from pathlib import Path
import sys
def change(path, pairs):
 p=Path('crates/'+path)
 s=p.read_text()
 for a,b in pairs:
  if sys.argv[1]=='off':a,b=b,a
  assert s.count(a)==1,(path,a)
  s=s.replace(a,b)
 p.write_text(s)
change('scandal-next/src/lattice.rs',[
('let early = if matches!(plan.shape()', '''eprintln!("choose {:?} {:?} {:?} {} {:?}",step.span,step.goal,step.kind,priced,step.dependencies.iter().map(|d|d.0.own).collect::<Vec<_>>());
            let early = if matches!(plan.shape()'''),
('// Only the final output of the entire', '''eprintln!("bound {id:?} {:?} {:?} {:?}", step.goal,step.prerequisite,step.parts);
            // Only the final output of the entire'''),
('let _sample = crate::counters::sample(crate::counters::Phase::Plan);','''let _sample = crate::counters::sample(crate::counters::Phase::Plan);
        eprintln!("region {:?}",region.rows);''')])
change('scandal-next/src/lattice/region/slots.rs',[('Some(Ask::Enter(layout.with(Box::new(self.program))))','''for i in 0..layout.len() {
            let slot = layout.get(i as u32).unwrap();
            let selection = &self.slots.scopes[layout.at() as usize].1[i].1;
            eprintln!("slot {} {i} {slot:?} {:?}",layout.at(),selection.as_set().to_runs_vec());
        }
        Some(Ask::Enter(layout.with(Box::new(self.program))))''')])
change('scandal-next-vortex/examples/lattice.rs',[('let mut fetch = |_: Name<\'_>, s: &Span| Ok(Bytes(self.bytes.slice_unaligned(s.bytes.start as usize..s.bytes.end as usize)));', '''let mut fetch = |name: Name<'_>, s: &Span| {eprintln!("fetch {name:?} {s:?}"); Ok(Bytes(self.bytes.slice_unaligned(s.bytes.start as usize..s.bytes.end as usize)))};''')])
