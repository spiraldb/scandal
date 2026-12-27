#!/usr/bin/env python3
"""Compare two builds quickly on a busy machine. No lock on the machine, no waiting for quiet.

  benchmarks/ab.py [-w WORKERS] [-r ROUNDS] [-s SLICE_MS] -- CMD_A -- CMD_B

Both commands loop over the same work (compare: --reps N, duckdb_native_suites: its third argument) on the same
cores. A and B alternate every few milliseconds by stop and continue, so noise of the machine hits both alike and the
RATIO is good to about 1%; the absolute times are not comparable between runs. Each round swaps which one starts.
Linux only. Reads per-iteration medians from `sample,wall_ns,cpu_ns,...` lines (duckdb_native_suites with
SCANDAL_ANSWER set) or from the table printed by scandal-next-datafusion's `compare` example.
"""
import argparse, fcntl, os, signal, statistics as st, subprocess as sp, sys, tempfile, time

p = argparse.ArgumentParser(usage=__doc__); p.add_argument('-w', type=int, default=1)
p.add_argument('-r', type=int, default=3); p.add_argument('-s', type=float)
p.add_argument('cmd', nargs=argparse.REMAINDER); o = p.parse_args()
cmds = [[]]
for x in o.cmd[o.cmd[0] == '--':]: cmds.append([]) if x == '--' else cmds[-1].append(x)
assert len(cmds) == 2 and all(cmds), 'two commands, separated by --'
phys = os.cpu_count() // 2
lanes = [list(range(i, i + o.w)) for i in range(0, phys - o.w + 1, o.w)][::-1]
locks = os.path.join(tempfile.gettempdir(), f'ab-lanes-{os.getuid()}')
os.makedirs(locks, exist_ok=True)

def lane():
    """The first set of free cores; waits only if every set is measuring."""
    while True:
        for cores in lanes:
            held = []
            for c in cores:
                f = open(os.path.join(locks, str(c)), 'w')
                try: fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB); held.append(f)
                except OSError: break
            if len(held) == len(cores): return cores, held
        time.sleep(.2)

def read(text):
    s = [l.split(',') for l in text.splitlines() if l.startswith('sample,')]
    if s: s = s[len(s) > 3:]; return [st.median(float(x[i]) / 1e6 for x in s) for i in (1, 2)] + [' '.join(s[-1][3:])]
    t = [l for l in text.splitlines() if l.count(' | ') >= 3 and l.count(',') >= 4 and not l.startswith('query')]
    if not t: sys.exit('no samples in: ' + text[-400:])
    c = t[-1].split(' | ')[2].split(','); return [float(c[2]), float(c[3]) * 1e3, f'reads {c[0]} bytes{c[1]}']

cores, held = lane()
env = dict(os.environ, TOKIO_WORKER_THREADS=str(o.w), RAYON_NUM_THREADS=str(o.w))
gap = (o.s or (20 if o.w == 1 else 100)) / 1000
ratios = {'cpu': [], 'wall': []}
for r in range(o.r):
    order = [0, 1] if r % 2 == 0 else [1, 0]; ps = [None, None]
    for i in order:
        ps[i] = sp.Popen(['taskset', '-c', ','.join(map(str, cores))] + cmds[i], stdout=sp.PIPE, stderr=sp.PIPE, text=True, env=env)
        if i == order[1]: os.kill(ps[i].pid, signal.SIGSTOP)
    on = order[0]
    try:
        while all(q.poll() is None for q in ps):
            time.sleep(gap); os.kill(ps[on].pid, signal.SIGSTOP); on ^= 1; os.kill(ps[on].pid, signal.SIGCONT)
    finally:
        for q in ps:
            if q.poll() is None: os.kill(q.pid, signal.SIGCONT)
    out = [q.communicate() for q in ps]
    for q, (_, e) in zip(ps, out):
        if q.returncode: sys.exit(e[-800:])
    a, b = (read(x[0]) for x in out)
    ratios['cpu'].append(b[1] / a[1]); ratios['wall'].append(b[0] / a[0])
    print(f'round {r+1}: cpu ms {a[1]:.2f} {b[1]:.2f} ratio {b[1]/a[1]:.3f} | {a[2]} | {b[2]}', flush=True)
if o.w == 1: del ratios['wall']  # one core is shared by turns
for k, v in ratios.items(): print(f'{k} B/A {st.median(v):.3f} ({min(v):.3f} to {max(v):.3f})')
