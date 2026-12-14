"""Recompute the paired offline order comparison using the standard library."""

import csv
from itertools import permutations
from pathlib import Path
from statistics import median, quantiles

REFERENCE = range(3)
HELD = range(3, 10)
ELIGIBLE = ["Shift", "Shared", "Clustered", "Scattered", "Four"]
STREAMS = ELIGIBLE + ["Correlated", "Overlap"]
SAMPLES = {}

with Path(__file__).with_suffix(".csv").open() as source:
    for sample in csv.DictReader(source):
        policy = sample["policy"]
        if policy == "fixed":
            policy = sample["chosen"]
        key = int(sample["rep"]), sample["stream"], int(sample["domain"]), policy
        assert key not in SAMPLES
        SAMPLES[key] = sample


def domains(stream):
    return range(8 if stream == "Shift" else 2)


def value(rep, stream, domain, policy, metric="wall_ns"):
    sample = SAMPLES[rep, stream, domain, policy]
    if metric in ("wall_ns", "first_ns"):
        return (int(sample[metric]) + int(sample["plan_ns"])) / 1e6
    return int(sample[metric])


def fixed(stream):
    width = len(SAMPLES[0, stream, 0, "ewma"]["chosen"])
    return ["".join(p) for p in permutations("abcd"[:width])]


def rotations(order):
    return [order[i] + order[:i] + order[i + 1:] for i in range(min(len(order), 3))]


def select(stream, scope, candidates=None):
    def score(policy):
        return median(
            sum(value(r, stream, d, policy) for d in scope) for r in REFERENCE
        )

    return min(candidates or fixed(stream), key=score)


# Freeze the best order for every possible entering order before scoring.
UNRESTRICTED = {
    (s, d): select(s, [d]) for s in STREAMS for d in domains(s)
}
REACHABLE = {
    (s, d, entering): select(s, [d], rotations(entering))
    for s in STREAMS
    for d in domains(s)
    for entering in fixed(s)
}


def lookup(r, stream, d, policy):
    if policy == "ref":
        return UNRESTRICTED[stream, d]
    if policy == "bounded":
        entering = SAMPLES[r, stream, d, "ewma"]["current"]
        return REACHABLE[stream, d, entering]
    return policy


def report(stream):
    sequence = domains(stream)
    best = select(stream, sequence)
    reference = [UNRESTRICTED[stream, d] for d in sequence]

    def sums(policy, metric="wall_ns"):
        def at(r, d):
            name = lookup(r, stream, d, policy)
            return value(r, stream, d, name, metric)

        return [sum(at(r, d) for d in sequence) for r in HELD]

    policies = ["ewma", best, "ref", "shadow", "bounded"]
    wall = [sums(p) for p in policies]
    ewma, _, ref, shadow, bounded = wall
    gap = [e - b for e, b in zip(ewma, ref)]
    saved = [e - s for e, s in zip(ewma, shadow)]
    waves = [median(sums(p, "waves")) for p in policies]
    closure = "n/a"
    assert (waves[0] > waves[2]) == (stream in ELIGIBLE)
    if stream in ELIGIBLE and median(gap) > 0:
        closure = f"{100 * median(saved) / median(gap):.1f}%"
    print(f"{stream:<11} fixed={best} ref={','.join(reference)}")
    print("  columns: ewma, fixed, unrestricted, shadow, reachable")
    print("  wall ms", [round(median(v), 3) for v in wall], "waves", waves)
    print("  first ms", [round(median(sums(p, 'first_ns')), 3) for p in policies])
    print("  cold bytes", [median(sums(p, 'cold_bytes')) for p in policies])
    print("  reads", [median(sums(p, 'reads')) for p in policies])
    print(f"  saved {median(saved):.3f} [{min(saved):.3f},{max(saved):.3f}] ms")
    print(f"  gap {median(gap):.3f} ms closed {closure}")
    bounded_gap = median(e - b for e, b in zip(ewma, bounded))
    print(f"  reachable gap {bounded_gap:.3f} ms")
    if stream == "Four":
        for r in HELD:
            current = SAMPLES[r, stream, 1, "ewma"]["current"]
            assert current.endswith("ba")
            assert all(
                value(r, stream, 1, order, "waves") == 5
                for order in rotations(current)
            )
            fourth = current[3] + current[:3]
            assert value(r, stream, 1, fourth, "waves") == 4
    for p in ["ewma", "shadow", "bounded"]:
        choices = {
            tuple(
                SAMPLES[r, stream, d, lookup(r, stream, d, p)]["chosen"]
                for d in sequence
            )
            for r in HELD
        }
        print(" ", p, sorted(choices))
        if stream == "Shift" and p != "bounded":
            lag = [
                next(
                    (d for d in range(4) if SAMPLES[r, stream, d + 4, p]["chosen"] == "ab"),
                    4,
                )
                for r in HELD
            ]
            print("    post-shift domains until first A", lag)
    cold = [
        value(r, stream, 0, "shadow") - value(r, stream, 0, "ewma") for r in HELD
    ]
    print(f"  cold-start change {median(cold):.3f} ms")


def p95(measures):
    return quantiles(measures, n=100, method="inclusive")[94]


def pooled(streams):
    def total(policy, r):
        return sum(
            value(r, stream, d, lookup(r, stream, d, policy))
            for stream in streams
            for d in domains(stream)
        )

    def savings(policy):
        return [total("ewma", r) - total(policy, r) for r in HELD]

    saved = savings("shadow")
    print(f"{len(streams)} streams saved {median(saved):.3f} ms")
    for policy in ("ref", "bounded"):
        gaps = savings(policy)
        paired = [100 * s / g for s, g in zip(saved, gaps)]
        print(f"  {policy} available {median(gaps):.3f} ms")
        print(f"  gap closed {100 * median(saved) / median(gaps):.2f}%")
        print(f"  paired closure range [{min(paired):.2f}, {max(paired):.2f}]%")


def audit():
    overhead = []
    noise = []
    regressions = []
    for stream in STREAMS:
        legal = fixed(stream)
        for d in domains(stream):
            changes = []
            for r in [*REFERENCE, *HELD]:
                samples = [SAMPLES[r, stream, d, p] for p in [*legal, "ewma", "shadow"]]
                assert len({s["rows"] for s in samples}) == 1
                assert len({s["current"] for s in samples}) == 1
                current = SAMPLES[r, stream, d, "ewma"]
                assert current["current"] == current["chosen"]
                choices = rotations(current["current"])
                assert SAMPLES[r, stream, d, "shadow"]["chosen"] in choices
                if stream == "Overlap":
                    assert all(s["rows"] == "9216" and s["dispatch"] == "a" for s in samples)
                for p in ("ewma", "shadow"):
                    order = SAMPLES[r, stream, d, p]["chosen"]
                    assert SAMPLES[r, stream, d, p]["dispatch"] == SAMPLES[
                        r, stream, d, order
                    ]["dispatch"]
                    for metric in ["waves", "cold_bytes", "reads", "dict_hits"]:
                        assert value(r, stream, d, p, metric) == value(
                            r, stream, d, order, metric
                        )
                if r not in HELD:
                    continue
                overhead.append(value(r, stream, d, "shadow", "plan_ns"))
                chosen = SAMPLES[r, stream, d, "shadow"]["chosen"]
                shadow = value(r, stream, d, "shadow")
                fixed_ms = value(r, stream, d, chosen)
                noise.append(abs(shadow - overhead[-1] / 1e6 - fixed_ms))
                ewma = value(r, stream, d, "ewma")
                changes.append(100 * (shadow / ewma - 1))
            regressions.append((median(changes), max(changes), stream, d))
    assert len(SAMPLES) == 1400
    print("Planning ns p50/p95/max", median(overhead), p95(overhead), max(overhead))
    print("Identical order abs delta ms p50/p95", median(noise), p95(noise))
    print("Worst median %", max(regressions))
    print("Worst single pair %", max(regressions, key=lambda t: t[1]))


if __name__ == "__main__":
    audit()
    pooled(ELIGIBLE)
    pooled(STREAMS)
    for name in STREAMS:
        report(name)
