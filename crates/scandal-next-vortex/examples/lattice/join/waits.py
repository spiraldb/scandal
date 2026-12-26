"""Summarize JOIN_IDLE traces. Times in worker seconds, bytes in MB."""
import bisect
import collections
import sys


def summarize(path):
    readers, edges, states = [], [0], [('empty', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)]
    previous = {}
    ns = collections.Counter()
    weighted = collections.Counter()
    with open(path) as stream:
        for row in stream:
            worker, time, phase, *rest = row.rstrip().split(',')
            if worker == 'reader':
                readers.append(int(phase))
                continue
            t = int(time)
            if worker == 'gate':
                edges.append(t)
                states.append((phase, *map(int, rest)))
                continue
            start, last = previous.get(worker, (t, phase))
            previous[worker] = t, phase
            if last != 'park' or len(edges) == 1:
                ns[last] += t-start
                continue
            i = bisect.bisect_right(edges, start)-1
            while start < t:
                stop = min(t, edges[i+1]) if i+1 < len(edges) else t
                reason, _, notified, reads, flying, free, raw, values, outputs, fresh, ready, queued, busy = states[i]
                if notified & (1 << int(worker)):
                    reason = 'wake_delay'
                dt = stop-start
                ns['park'] += dt
                ns[reason] += dt
                for key, value in zip(('reads','flight_MB','free','raw_MB','values_MB','outputs_MB','busy','suffix_free'),
                                      (reads,flying/1e6,free,raw/1e6,values/1e6,outputs/1e6,busy,int(free and fresh > 0))):
                    weighted[key] += value*dt
                i += 1
                start = stop
    kinds = 'park flight bytes values outputs host bound cover refill failure assigned wake_delay empty lock'.split()
    times = [ns[k]/1e9 for k in kinds]
    cpu = [n/1e9 for n in sorted(readers,reverse=True)[:2]]
    print(path, *(f'{x:.4f}' for x in times+cpu),
          *(f'{v/max(1,ns["park"]):.2f}' for v in weighted.values()))


if __name__ == '__main__':
    print('trace park flight bytes values outputs host bound cover refill failure assigned wake_delay empty lock reader1 reader2 reads flight_MB free raw_MB values_MB outputs_MB busy suffix_free')
    for name in sys.argv[1:]:
        summarize(name)
