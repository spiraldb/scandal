"""Apply or remove the two shadow checks in a clean worktree. Never changes a result."""
from pathlib import Path
import sys

base = Path("crates/scandal-next/src/lattice")
def hook(file, anchor, replacement):
    path = base / file
    if sys.argv[1] == "remove":
        anchor, replacement = replacement, anchor
    else:
        assert sys.argv[1] == "apply"
    src = path.read_text()
    assert src.count(anchor) == 1 and (sys.argv[1] == 'remove' or replacement not in src)
    path.write_text(src.replace(anchor, replacement))

entry = '        Some(Ask::Enter(layout.with(Box::new(self.program))))'
hook('region/slots.rs',entry,'''        probe::verify(&layout,&self.slots.scopes[layout.at() as usize].1,&self.slots.pending);
''' + entry)
hook('region/slots.rs','mod program;', '''mod program;
#[path = "../../../../../docs/next/shape/bind.rs"]
mod probe;''')
header = '''    pub(super) fn choose(&self, f:&Facts, span:Range<u64>, reduction:Option<&(&Output,Candidate)>,
                         view:&dyn Standings) -> (Candidate,bool) {'''
hook('ledger.rs',header,header+'''
        let winner = probe::select(self,f,span.clone(),reduction,view);
        let actual = self.reference(f,span,reduction,view);
        probe::check(f,winner,&actual);
        actual
    }

''' + header.replace('pub(super) fn choose','fn reference'))
hook('ledger.rs','use super::*;', '''use super::*;
#[path = "../../../../docs/next/shape/choice.rs"]
mod probe;''')
