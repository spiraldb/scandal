#!/usr/bin/env python3
"""Compare two builds quickly on a busy machine (Linux).

  benchmarks/ab.py [-w WORKERS] [-r ROUNDS] [-s SLICE_MS] -- COMMAND_A -- COMMAND_B

Both commands loop over the same small work on the same cores. They take turns
of a few milliseconds by stop and continue, so other load slows both alike. The
CPU ratio is good to about 1-2%, the wall ratio (several workers only) to about
5%. Absolute times are not comparable between runs.
Each round swaps which command starts. Several instances use different cores.

Medians per iteration come from `sample,wall_ns,cpu_ns,...` lines, as printed by
duckdb_native_suites or vortex_native_suites with SCANDAL_ANSWER set (argument
three sets repetitions),
or from the table of scandal-datafusion's `compare` example with `--reps N`.
"""

import argparse
import fcntl
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import time


def arguments():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("-w", "--workers", type=int, default=1)
    parser.add_argument("-r", "--rounds", type=int, default=3)
    parser.add_argument("-s", "--slice-ms", type=float)
    options = sys.argv[1:]
    split = options.index("--") if "--" in options else len(options)
    args = parser.parse_args(options[:split])
    commands = [[]]
    for word in options[split + 1 :]:
        if word == "--":
            commands.append([])
        else:
            commands[-1].append(word)
    if len(commands) != 2 or not all(commands):
        parser.error("expected: [options] -- COMMAND_A -- COMMAND_B")
    if not 0 < args.workers <= os.cpu_count():
        parser.error("more workers than cores")
    return args, commands


def free_cores(count):
    """Lock the first free set of cores. Waits only if every set is in use."""
    locks = os.path.join(tempfile.gettempdir(), f"ab-cores-{os.getuid()}")
    os.makedirs(locks, exist_ok=True)
    usable = max(count, os.cpu_count() // 2)
    starts = range(0, usable - count + 1, count)
    while True:
        for start in reversed(starts):
            cores, held = range(start, start + count), []
            for core in cores:
                lock = open(os.path.join(locks, str(core)), "w")
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    break
                held.append(lock)
            if len(held) == count:
                return ",".join(map(str, cores)), held
        time.sleep(0.2)


def medians(text):
    """Wall ms, CPU ms and the counts of one command."""
    samples = [line.split(",") for line in text.splitlines() if line.startswith("sample,")]
    if samples:
        samples = samples[len(samples) > 3 :]
        wall, cpu = (statistics.median(float(s[i]) / 1e6 for s in samples) for i in (1, 2))
        return wall, cpu, " ".join(samples[-1][3:])
    for line in reversed(text.splitlines()):
        cells = line.split(" | ")
        if len(cells) >= 4 and cells[2].count(",") == 4 and cells[0] != "query":
            reads, size, wall, cpu, _ = cells[2].split(",")
            return float(wall), float(cpu) * 1e3, f"{reads} reads,{size} bytes"
    sys.exit("no samples in the output: " + text[-400:])


def take_turns(commands, first, cores, env, pause):
    running = [None, None]
    try:
        for i in (first, 1 - first):
            running[i] = subprocess.Popen(
                ["taskset", "-c", cores, *commands[i]],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
            )
            if i != first:
                running[i].send_signal(signal.SIGSTOP)
        turn = first
        while all(p.poll() is None for p in running):
            time.sleep(pause)
            running[turn].send_signal(signal.SIGSTOP)
            turn = 1 - turn
            running[turn].send_signal(signal.SIGCONT)
        for p in running:
            p.send_signal(signal.SIGCONT)
        outputs = [p.communicate() for p in running]
    finally:
        for p in running:
            if p and p.poll() is None:
                p.kill()
    for p, (_, errors) in zip(running, outputs):
        if p.returncode:
            sys.exit(errors[-800:] or f"exit code {p.returncode}")
    return [medians(output) for output, _ in outputs]


def main():
    args, commands = arguments()
    # The locks last as long as the names that hold them.
    cores, _held = free_cores(args.workers)
    workers = str(args.workers)
    env = dict(os.environ, TOKIO_WORKER_THREADS=workers, RAYON_NUM_THREADS=workers)
    pause = (args.slice_ms or (20 if args.workers == 1 else 100)) / 1000
    ratios = {"CPU": [], "wall": []}
    for number in range(args.rounds):
        a, b = take_turns(commands, number % 2, cores, env, pause)
        ratios["wall"].append(b[0] / a[0])
        ratios["CPU"].append(b[1] / a[1])
        print(f"round {number + 1}: CPU ms {a[1]:.2f} {b[1]:.2f} | {a[2]} | {b[2]}", flush=True)
    if args.workers == 1:
        # Iterations are about as long as a turn, so wall time says nothing.
        del ratios["wall"]
    for name, values in ratios.items():
        middle = statistics.median(values)
        print(f"{name} B/A {middle:.3f} ({min(values):.3f} to {max(values):.3f})")


if __name__ == "__main__":
    main()
