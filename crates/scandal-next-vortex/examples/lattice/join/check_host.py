"""Check a Linux join-time strace for the local Parquet comparisons in parallel.md."""

import sys
from collections import Counter


def check(path):
    readers = set()
    host = None
    scans = results = 0
    with open(path) as trace:
        for line in trace:
            tid, call = line.split(maxsplit=1)
            if call.startswith('prctl(PR_SET_NAME, "scandal-read"'):
                readers.add(tid)
            if call.startswith("clock_gettime(CLOCK_PROCESS_CPUTIME_ID"):
                # A scan has two process samples. Exclude setup and footer reads.
                if host is None:
                    host = tid
                    reads = Counter()
                    clocks = waits = 0
                else:
                    assert host == tid
                    host = None
                    scans += 1
            elif host is not None:
                if call.startswith("pread64("):
                    reads[tid] += 1
                elif call.startswith("clock_gettime(CLOCK_THREAD_CPUTIME_ID"):
                    clocks += 1
                elif tid == host and call.startswith("futex(") and "FUTEX_WAIT" in call:
                    waits += 1
            elif call.startswith('write(1, "'):
                results += 1
                assert results == scans, "missing process clocks or result"
                query, width, side, *_ = call.split('"')[1].split(',')
                print(query, width, side, sum(reads.values()), clocks, waits)
                assert clocks == 0, "per-recipe CPU clocks"
                assert 0 < len(reads) <= 2 and reads.keys() <= readers, reads
                # The caller collects one report per worker. Allow retries,
                # but catch going back to one park per output notification.
                assert waits <= 2 * int(width), "caller draining batches"
    assert host is None and scans == results == 6, "need JOIN_WARM=1, one query and one width"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: check_host.py TRACE [TRACE ...]")
    for path in sys.argv[1:]:
        check(path)
