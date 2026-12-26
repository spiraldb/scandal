"""Read the separate-callers=3 dumps and the independent trace in turn order."""
from collections import Counter, defaultdict
from pathlib import Path
import re
import sys


def read(path):
    names = {}
    edges = defaultdict(Counter)
    own = Counter()
    callee = None
    with path.open() as dump:
        for line in dump:
            if line.startswith(('fn=', 'cfn=')):
                key, _, name = line.rstrip().partition(')')
                i = int(key.split('(')[1])
                if name:
                    names[i] = name.strip().split("'")[0]
                if line.startswith('cfn='):
                    callee = i
                else:
                    caller = i
            elif line[0] in '0123456789+*-':
                amount = int(line.split()[1])
                if callee is None:
                    own[caller] += amount
                else:
                    edges[caller][callee] += amount
                    callee = None
    inclusive = {i: own[i] + sum(edges[i].values()) for i in names}
    return names, edges, inclusive


def trace(path):
    turns = []
    with path.open() as log:
        for line in log:
            if line.startswith('region '):
                start = int(line.split()[1].split('.')[0])
                turns.append([start, 0, 0])
            elif line.startswith('choose '):
                turns[-1][1] += 1
            elif line.startswith('slot '):
                turns[-1][2] += 1
    return turns


def bucket(name, parent):
    if re.search(r'ExecutionCtx|uses_table|top_field_ordinal|Groups>::bind|BoundFieldExt', name):
        return 'Q'
    if parent == 'price':
        if 'ledger::Candidate' in name and re.search('grow|drop|into_iter|from_iter|extend|reserve|smallvec.*::push', name):
            return 'lists'
        return parent
    if parent in ['wire', 'facts']:
        return parent
    if re.search(r'::(choose|wait_for_entries)$', name):
        return 'price'
    if re.search(r'::(fields|piece|visit|insert|follow|child|collect|column|flags|branch|unwrap_node)$', name) and re.search('Placed|Facts|Lattice', name):
        return 'place'
    if re.search(r'::(layout|project|bind|expression|aggregate|columns|open|discover|release_ready|release|gate|finish|enter|output_column|cell|unlock|add)$|drop_glue::<scandal_next::lattice::region::slots::Layout>', name):
        return 'wire'
    if re.search(r'::(describe|learn|tighten|cover|reduce|visible|eligible|undecided|divide|boundary|observe)$|scandal_next::region::|scandal_next::selection::|::row_set::', name):
        return 'facts'
    return parent


def planner(names, edges, inclusive):
    totals = Counter()

    def visit(i, value, category):
        totals[category] += value
        if re.search('::(next|resume|advance|choose|cover|reduce|aggregate|columns)$', names[i]):
            for child, cost in edges[i].items():
                totals[category] -= cost
                visit(child, cost, bucket(names[child], category))

    root, = [i for i, s in names.items() if s.startswith('<scandal_next::lattice::Lattice as') and s.endswith('::next')]
    visit(root, inclusive[root], 'loop')
    assert sum(totals.values()) == inclusive[root] and min(totals.values()) >= 0
    totals['Ir'] = inclusive[root]
    return totals


def report(directory, log):
    turns = trace(log)
    seventh = sorted({start for start, _, _ in turns})[6]
    groups = defaultdict(Counter)
    dumps = {int(p.suffix[1:]): p for p in directory.glob('callgrind.out.*.*')}
    assert len(dumps) == len(turns)
    print(directory, len(turns), 'turns')
    for turn, (start, choices, slots) in enumerate(turns, 1):
        names, edges, inclusive = read(dumps[turn])
        if turn == 1:
            probe = any(s.endswith('::compete') for s in names.values())
            # The first turn normally only names sources.
            probe = probe or directory.parent.name == 'probe'
            if not probe:
                print('Bind', sum(inclusive[i] for i, s in names.items()
                                  if s.startswith('<scandal_next::lattice::Lattice>::new::') and 'closure' not in s))
        if probe:
            values = Counter(slots=slots, choices=choices)
            for i, name in names.items():
                if name.endswith(('::fill_slots', '::retire_slots', '::compete')):
                    values[name.split('::')[-1]] += inclusive[i]
            assert bool(values['compete']) == bool(choices)
            assert bool(values['fill_slots']) == bool(slots)
        else:
            values = planner(names, edges, inclusive)
        groups[start].update(values)
    total = sum(groups.values(), Counter())
    print('Total', total)
    print('Seventh', groups[seventh])
    print('Mean', {k: round(v/len(groups)) for k, v in total.items()})
    print('Max', {k: max(g[k] for g in groups.values()) for k in total})


for case in ['like', 'half', 'sum', 'one']:
    report(Path(sys.argv[1]) / case, Path(sys.argv[2]) / case / 'errors')
