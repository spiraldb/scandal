"""Deterministic parser and schema builder for `docs/benchmarks-data.js` (`window.scanBenchmarksV2`)."""
import csv
import hashlib
import json
import re
from collections import defaultdict
from statistics import median

from measurements import DOCS, FORMATS, pinned_cores, positive, require

V2_REL = "measurements/xeon-20261219-v2"
DUCK_CORES_REL = "measurements/xeon-20261219-cores/samples.csv"


def _sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _h_query(name):
    return name if name.startswith("H-") else f"H-{name}"


def _kv_tokens(line):
    return dict(token.split("=", 1) for token in line.split()[1:])


def _parse_size_mib(token):
    token = token.strip()
    if token.endswith("M"):
        return float(token[:-1])
    raise ValueError(f"expected MiB token ending in 'M', got {token!r}")


def _parse_ms_gets_mib(cell):
    m = re.fullmatch(r"\*?\*?([0-9.]+)ms(?:\s+\(([0-9]+)g/([0-9.]+)M\))?\*?\*?", cell.replace("`", "").strip())
    require(m is not None, f"cannot parse optimizer rule cell: {cell!r}")
    out = {"ms": positive(float(m[1]))}
    if m[2] is not None:
        out["gets"] = int(m[2])
        out["mib"] = float(m[3])
    return out


def verify_manifest(v2_dir):
    manifest_path = v2_dir / "manifest.json"
    require(manifest_path.is_file(), f"missing v2 manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text())
    files = manifest.get("files")
    require(isinstance(files, dict) and len(files) == 21,
            f"expected 21 files in v2 manifest, got {0 if not isinstance(files, dict) else len(files)}")
    for name, expected in files.items():
        path = v2_dir / name
        if not path.is_file():
            raise ValueError(f"missing v2 measurement file: {path}")
        actual = _sha256(path)
        if actual != expected:
            raise ValueError(f"SHA-256 mismatch for {path}: expected {expected}, got {actual}")
    return manifest


def _parse_latency_sweep(v2_dir):
    ttfb_order = [0, 5, 30, 100]
    query_order = ["H-Q6", "H-Q14", "H-Q1"]
    series = {q: defaultdict(list) for q in query_order}
    for line in (v2_dir / "latency_sweep.txt").read_text().splitlines():
        if not line.startswith("lat_sweep "):
            continue
        tok = _kv_tokens(line)
        q = tok["query"]
        series[q][tok["engine"]].append({
            "ttfb_ms": int(tok["ttfb_ms"]),
            "warm_ms": round(positive(float(tok["warm_ms"])), 3),
            "first_ms": round(positive(float(tok["first_ms"])), 3),
            "gets": int(tok["gets"]),
            "bytes": int(tok["bytes"]),
        })
    for q in query_order:
        for eng, pts in series[q].items():
            pts.sort(key=lambda p: p["ttfb_ms"])
            require([p["ttfb_ms"] for p in pts] == ttfb_order, f"incomplete latency sweep for {q} {eng}")
    return {
        "source": f"{V2_REL}/latency_sweep.txt",
        "dataset_id": "tpch_sf1",
        "ttfb_ms": ttfb_order,
        "queries": query_order,
        "series": {q: dict(series[q]) for q in query_order},
    }


def _parse_cold_nvme(v2_dir):
    queries = ["H-Q1", "H-Q6", "H-Q14", "H-Q18"]
    engines = ["df-parquet", "scandal-df-pq+opt", "vortex-datafusion", "scandal-df-vx+opt"]
    samples = defaultdict(list)
    disk_bytes = defaultdict(list)
    for line in (v2_dir / "cold_nvme.txt").read_text().splitlines():
        if not line.startswith("latency "):
            continue
        tok = _kv_tokens(line)
        if tok["state"] != "warm":
            continue
        q = _h_query(tok["query"])
        eng = tok["engine"]
        store = tok["store"]
        if q not in queries or eng not in engines:
            continue
        samples[(store, q, eng)].append(positive(float(tok["final_ms"])))
        disk_bytes[(store, q, eng)].append(int(tok["disk_read_bytes"]))
    rows = []
    for q in queries:
        for eng in engines:
            warm_vals = samples[("NVMe", q, eng)]
            cold_vals = samples[("NVMe_evict", q, eng)]
            require(len(warm_vals) == 3 and len(cold_vals) == 3, f"expected 3 warm/cold samples for {q} {eng}")
            rows.append({
                "query": q,
                "engine": eng,
                "warm_ms": round(median(warm_vals), 3),
                "cold_ms": round(median(cold_vals), 3),
                "cold_disk_bytes": int(round(median(disk_bytes[("NVMe_evict", q, eng)]))),
            })
    return {
        "source": f"{V2_REL}/cold_nvme.txt",
        "dataset_id": "tpch_sf10",
        "queries": queries,
        "rows": rows,
    }


def _parse_duckdb_s3_5way(v2_dir):
    col_names = ["duckdb_db", "duckdb_pq", "scandal_db", "scandal_pq", "scandal_vx"]
    pat = re.compile(r"([0-9.]+)ms\s+\(\s*([0-9]+)G\)")
    queries = []
    totals = None
    for line in (v2_dir / "duckdb_s3_5way.txt").read_text().splitlines():
        if "|" not in line or line.startswith("Query") or line.startswith("-"):
            continue
        parts = [p.strip() for p in line.split("|")]
        require(len(parts) == 6, f"unexpected duckdb_s3_5way row: {line}")
        entry = {}
        for col, cell in zip(col_names, parts[1:], strict=True):
            m = pat.fullmatch(cell)
            require(m is not None, f"cannot parse duckdb_s3_5way cell: {cell!r}")
            entry[col] = {"ms": round(positive(float(m[1])), 3), "gets": int(m[2])}
        if parts[0].startswith("TOTAL"):
            totals = entry
        else:
            queries.append({"name": parts[0], **entry})
    require(queries and totals is not None, "incomplete duckdb_s3_5way.txt")
    return {
        "source": f"{V2_REL}/duckdb_s3_5way.txt",
        "dataset_id": "tpch_sf1",
        "queries": queries,
        "totals": totals,
    }


def _parse_df_cores(path):
    counts = [1, 2, 4, 6, 8, 12, 16]
    tpch = ["Q1", "Q6", "Q12"]
    times = {}
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            key = (row["host"], row["format"], row["query"], int(row["cores"]), row["reader"])
            require(key not in times, f"duplicate df core sample {key}")
            times[key] = median(positive(float(row[f"sample_{i}_ms"])) for i in (1, 2, 3))
    panels = {}
    for fmt in FORMATS:
        panel = panels[f"df-{fmt}"] = {}
        for q in tpch:
            hq = _h_query(q)
            panel[hq] = {"cores": counts}
            for reader in ("scandal", "native"):
                vals = [times.pop(("df", fmt, q, n, reader), None) for n in counts]
                require(None not in vals, f"missing df core sample for {fmt} {q} {reader}")
                panel[hq][reader] = [round(v, 3) for v in vals]
        panel["SF10"] = {"cores": counts}
        for reader in ("scandal", "native"):
            panel["SF10"][reader] = [
                round(sum(group), 3)
                for group in zip(*(panel[_h_query(q)][reader] for q in tpch), strict=True)
            ]
    require(not times, f"unexpected df core samples: {list(times)}")
    return panels


def _parse_pinned_cores(docs_dir, v2_dir):
    duck_raw = pinned_cores(docs_dir / DUCK_CORES_REL)
    duck_panels = {}
    for key, panel in duck_raw.items():
        new_panel = {}
        for q, series in panel.items():
            out_q = _h_query(q) if q in ("Q1", "Q6", "Q12") else q
            new_panel[out_q] = {
                "cores": list(series["cores"]),
                "scandal": [round(v, 3) for v in series["scandal"]],
                "native": [round(v, 3) for v in series["native"]],
            }
        duck_panels[key] = new_panel
    df_panels = _parse_df_cores(v2_dir / "core_scaling_df.csv")
    return {
        "sources": {
            "duck": DUCK_CORES_REL,
            "df": f"{V2_REL}/core_scaling_df.csv",
        },
        "cores": [1, 2, 4, 6, 8, 12, 16],
        "panels": {**duck_panels, **df_panels},
    }


def _parse_layout_rg(v2_dir, local):
    queries = ["H-Q1", "H-Q6", "H-Q10", "H-Q13", "H-Q18", "H-Q21"]
    df_raw = defaultdict(dict)
    for line in (v2_dir / "layout_rg_df.txt").read_text().splitlines():
        if "|" not in line or line.startswith("query") or line.startswith("-"):
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) == 8 and parts[0].startswith("Q"):
            df_raw[_h_query(parts[0])][parts[1]] = positive(float(parts[2]))
    duck_raw = {}
    for line in (v2_dir / "layout_rg_duck.txt").read_text().splitlines():
        if "|" not in line or line.startswith(("query", "SUM", "GEOMEAN", "-")):
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) == 7 and parts[0].startswith("Q"):
            duck_raw[_h_query(parts[0])] = [round(positive(float(parts[i])), 3) for i in (1, 2, 3, 4)]

    df_rg1m = {}
    for q in queries:
        e = df_raw[q]
        df_rg1m[q] = [
            round(e["df-parquet"], 3),
            round(e["scandal-df-pq+opt"], 3),
            round(e["vortex-datafusion"], 3),
            round(e["scandal-df-vx+opt"], 3),
        ]
    require(set(duck_raw) == set(queries), "incomplete layout_rg_duck.txt")
    return {
        "sources": {
            "df": f"{V2_REL}/layout_rg_df.txt",
            "duck": f"{V2_REL}/layout_rg_duck.txt",
        },
        "dataset_id": "tpch_sf1_rg1m",
        "queries": queries,
        "rg1m": {"df": df_rg1m, "duck": {q: duck_raw[q] for q in queries}},
        "rg122k": {
            "df": {q: list(local["df"][q[2:]]) for q in queries},
            "duck": {q: list(local["duck"][q[2:]]) for q in queries},
        },
    }


def _parse_wide_schema(v2_dir):
    rows = []
    for line in (v2_dir / "wide_schema.txt").read_text().splitlines():
        if "|" not in line or line.startswith("query") or line.startswith("-"):
            continue
        parts = [p.strip() for p in line.split("|")]
        require(len(parts) == 10, f"unexpected wide_schema row: {line}")
        rows.append({
            "query": parts[0],
            "engine": parts[1],
            "store": parts[2],
            "wall_ms": round(positive(float(parts[3])), 3),
            "rows_per_s": int(parts[4]),
            "gets": int(parts[5]),
            "bytes": int(parts[6]),
        })
    require(rows, "empty wide_schema.txt")
    return {
        "source": f"{V2_REL}/wide_schema.txt",
        "dataset_id": "wide_10k",
        "rows": rows,
    }


def _parse_memory_budget(v2_dir):
    suite2 = []
    suite3 = []
    section = None
    for line in (v2_dir / "memory_budget.txt").read_text().splitlines():
        if line.startswith("=== Suite 2:"):
            section = 2
            continue
        if line.startswith("=== Suite 3:"):
            section = 3
            continue
        if not line or "|" not in line or line.startswith(("qry", "-", "Completed cleanly:")):
            continue
        parts = [p.strip() for p in line.split("|")]
        if section == 2:
            require(len(parts) == 11, f"unexpected memory_budget suite2 row: {line}")
            suite2.append({
                "query": _h_query(parts[0]),
                "engine": parts[1],
                "med_ms": round(positive(float(parts[2])), 3),
                "mrows_s": round(float(parts[4]), 2),
                "pk_rss_mib": round(float(parts[6]), 2),
                "delta_rss_mib": round(float(parts[7]), 2),
                "pool_mib": round(float(parts[8]), 2),
            })
        elif section == 3:
            require(len(parts) == 7, f"unexpected memory_budget suite3 row: {line}")
            suite3.append({
                "query": _h_query(parts[0]),
                "spill_pool_mib": int(parts[1].removesuffix(" MiB").strip()),
                "engine": parts[2],
                "med_ms": round(positive(float(parts[3])), 3),
                "pk_rss_mib": round(float(parts[4]), 2),
                "pool_pk_mib": round(float(parts[5]), 2),
                "status": parts[6],
            })
    require(suite2 and suite3, "incomplete memory_budget.txt")
    return {
        "source": f"{V2_REL}/memory_budget.txt",
        "dataset_id": "tpch_sf10",
        "suite2": suite2,
        "suite3": suite3,
    }


def _parse_selectivity_sweep(v2_dir):
    selectivities = ["0", "0.01", "0.1", "1", "5", "10", "25", "50", "100"]
    raw = {"nvme": defaultdict(dict), "s3_30ms": defaultdict(dict)}
    for line in (v2_dir / "selectivity_sweep.txt").read_text().splitlines():
        if not line.startswith("sel_sweep "):
            continue
        tok = _kv_tokens(line)
        raw[tok["store"]][tok["reader"]][tok["sel_pct"]] = {
            "ms": round(positive(float(tok["median_ms"])), 3),
            "gets": int(tok["gets"]),
            "bytes": int(tok["bytes"]),
            "rows": int(tok["rows"]),
        }
    stores = {}
    for store in ("nvme", "s3_30ms"):
        stores[store] = {}
        for reader, by_sel in raw[store].items():
            require(set(by_sel) == set(selectivities), f"incomplete selectivity sweep {store} {reader}")
            stores[store][reader] = [by_sel[s] for s in selectivities]
    return {
        "source": f"{V2_REL}/selectivity_sweep.txt",
        "dataset_id": "selectivity_sweep",
        "selectivities": selectivities,
        "stores": stores,
    }


def _parse_hippodrome(v2_dir):
    eng_map = {
        "df-parquet": "df_pq",
        "scandal-df-pq": "sc_pq",
        "vortex-datafusion": "vx_v1",
        "scandal-df-vx": "sc_vx",
    }
    raw = {"s3_30ms": {}, "nvme": {}}
    order = {"s3_30ms": [], "nvme": []}
    for line in (v2_dir / "hippodrome.txt").read_text().splitlines():
        if not line.startswith("hippodrome "):
            continue
        tok = _kv_tokens(line)
        store = tok["store"]
        q = tok["query"]
        if q not in raw[store]:
            raw[store][q] = {"family": tok["family"], "query": q}
            order[store].append(q)
        raw[store][q][eng_map[tok["engine"]]] = {
            "ms": round(positive(float(tok["median_ms"])), 3),
            "first_ms": round(positive(float(tok["first_ms"])), 3),
            "gets": int(tok["gets"]),
            "bytes": int(tok["bytes"]),
            "rows": int(tok["rows"]),
        }
    stores = {}
    for store in ("s3_30ms", "nvme"):
        entries = [raw[store][q] for q in order[store]]
        require(len(entries) == 9, f"expected 9 hippodrome queries for {store}, got {len(entries)}")
        for e in entries:
            require(set(eng_map.values()).issubset(e), f"missing hippodrome engines for {store} {e['query']}")
        stores[store] = entries
    return {
        "source": f"{V2_REL}/hippodrome.txt",
        "dataset_id": "hippodrome_otel",
        "stores": stores,
    }


def _parse_optimizer_rules(v2_dir):
    nvme = []
    s3_30ms = []
    section = None
    for line in (v2_dir / "optimizer_rules.txt").read_text().splitlines():
        if line.startswith("### Local NVMe"):
            section = "nvme"
            continue
        if line.startswith("### Simulated Cloud S3"):
            section = "s3"
            continue
        if not line.startswith("| **"):
            continue
        parts = [p.strip() for p in line.strip("|").split("|")]
        require(len(parts) == 9, f"unexpected optimizer_rules row: {line}")
        query = parts[0].strip("*")
        rule = parts[1].strip("`")
        if section == "nvme":
            nvme.append({
                "query": query,
                "rule": rule,
                "df_pq_ms": _parse_ms_gets_mib(parts[2])["ms"],
                "sc_pq_def_ms": _parse_ms_gets_mib(parts[3])["ms"],
                "sc_pq_opt_ms": _parse_ms_gets_mib(parts[4])["ms"],
                "sc_vx_def_ms": _parse_ms_gets_mib(parts[5])["ms"],
                "sc_vx_opt_ms": _parse_ms_gets_mib(parts[6])["ms"],
            })
        elif section == "s3":
            s3_30ms.append({
                "query": query,
                "rule": rule,
                "df_pq": _parse_ms_gets_mib(parts[2]),
                "sc_pq_def": _parse_ms_gets_mib(parts[3]),
                "sc_pq_opt": _parse_ms_gets_mib(parts[4]),
                "sc_vx_def": _parse_ms_gets_mib(parts[5]),
                "sc_vx_opt": _parse_ms_gets_mib(parts[6]),
            })
    require(len(nvme) == 5 and len(s3_30ms) == 5, "expected 5 optimizer rule rows per store")
    return {
        "source": f"{V2_REL}/optimizer_rules.txt",
        "nvme": nvme,
        "s3_30ms": s3_30ms,
    }


def _parse_nested_s3(v2_dir):
    workloads = {}
    order = []
    for line in (v2_dir / "nested_s3.txt").read_text().splitlines():
        if "|" not in line or line.startswith(("workload", "-", "  ->")):
            continue
        parts = [p.strip() for p in line.split("|")]
        require(len(parts) == 6, f"unexpected nested_s3 row: {line}")
        name = parts[0]
        if name not in workloads:
            workloads[name] = {"name": name, "rows": int(parts[5]), "engines": {}}
            order.append(name)
        workloads[name]["engines"][parts[1]] = {
            "ms": round(positive(float(parts[2])), 3),
            "gets": int(parts[3]),
            "mib": round(float(parts[4]), 3),
        }
    return {
        "source": f"{V2_REL}/nested_s3.txt",
        "workloads": [workloads[name] for name in order],
    }


def _parse_lsm_compaction(v2_dir, merge_result):
    vx_groups = defaultdict(dict)
    vx_order = []
    for line in (v2_dir / "lsm_compaction.txt").read_text().splitlines():
        if "|" not in line or line.startswith(("disjoint", "-")):
            continue
        parts = [p.strip() for p in line.split("|")]
        require(len(parts) == 9, f"unexpected lsm_compaction row: {line}")
        key = (int(parts[0].removesuffix("%")), parts[1])
        if key not in vx_groups:
            vx_order.append(key)
        vx_groups[key][parts[2]] = parts
    vortex_4way = []
    for disjoint_pct, policy in vx_order:
        base = vx_groups[(disjoint_pct, policy)]["full-decode+recompress"]
        pt = vx_groups[(disjoint_pct, policy)]["VortexPassthroughWriter"]
        vortex_4way.append({
            "disjoint_pct": disjoint_pct,
            "policy": policy,
            "baseline_ms": round(positive(float(base[3])), 3),
            "passthrough_ms": round(positive(float(pt[3])), 3),
            "speedup": round(positive(float(pt[8].removesuffix("x"))), 3),
            "pt_zones": int(pt[5]),
            "out_mib": round(float(pt[7].removesuffix("M").strip()), 3),
        })

    df_parquet = {"single_key": [], "composite_key": []}
    current = None
    for line in (v2_dir / "lsm_df_parquet.txt").read_text().splitlines():
        if line.startswith("=== Workload A:"):
            current = "single_key"
            continue
        if line.startswith("=== Workload B:"):
            current = "composite_key"
            continue
        if current is None or "|" not in line or line.startswith(("disjoint", "-")):
            continue
        parts = [p.strip() for p in line.split("|")]
        require(len(parts) == 10, f"unexpected lsm_df_parquet row: {line}")
        df_parquet[current].append({
            "disjoint_pct": int(parts[0].removesuffix("%")),
            "policy": parts[1],
            "compactor": parts[2],
            "wall_ms": round(positive(float(parts[3])), 3),
            "mrows_s": round(float(parts[4]), 3),
            "in_mib_s": round(float(parts[5]), 3),
            "pt_zones": int(parts[6]),
            "out_mib": round(float(parts[8].removesuffix("M").strip()), 3),
            "speedup": round(positive(float(parts[9].removesuffix("x"))), 3),
        })
    require(len(vortex_4way) == 6 and df_parquet["single_key"] and df_parquet["composite_key"],
            "incomplete LSM compaction data")
    return {
        "sources": {
            "vortex": f"{V2_REL}/lsm_compaction.txt",
            "df_parquet": f"{V2_REL}/lsm_df_parquet.txt",
            "merge_pages": merge_result["source"],
        },
        "dataset_id": "lsm_4way",
        "vortex_4way": vortex_4way,
        "df_parquet": df_parquet,
        "merge_pages": merge_result["data"],
    }


def _parse_probes_v2(v2_dir):
    baselines = {}
    strategies = []
    for line in (v2_dir / "probes_v2.txt").read_text().splitlines():
        if line.startswith("probe_baseline "):
            tok = _kv_tokens(line)
            baselines[tok["reader"]] = {
                "p50_ms": round(positive(float(tok["p50_ms"])), 3),
                "p99_ms": round(positive(float(tok["p99_ms"])), 3),
                "gets": int(tok["gets"]),
                "bytes": int(tok["bytes"]),
            }
        elif "|" in line and not line.startswith(("Format", "-")):
            parts = [p.strip() for p in line.split("|")]
            require(len(parts) == 9, f"unexpected probes_v2 row: {line}")
            strategies.append({
                "format": parts[0],
                "strategy": parts[2],
                "total_ms": round(positive(float(parts[3].removesuffix("ms"))), 3),
                "p50_ms": None if parts[4] == "—" else round(positive(float(parts[4].removesuffix("ms"))), 3),
                "max_ms": None if parts[5] == "—" else round(positive(float(parts[5].removesuffix("ms"))), 3),
                "hit_pct": None if parts[6] == "—" else round(float(parts[6].removesuffix("%")), 2),
                "gets": int(parts[7]),
                "read_mib": round(float(parts[8]), 3),
            })
    require(set(baselines) == {"parquet-rs-concurrent", "parquet-rs-stream"}, "missing probe baselines")
    require(len(strategies) == 6, f"expected 6 probe strategies, got {len(strategies)}")
    return {
        "source": f"{V2_REL}/probes_v2.txt",
        "dataset_id": "probes_lineitem",
        "baselines": baselines,
        "strategies": strategies,
    }


def _parse_iceberg_deletes(v2_dir):
    delete_pcts = [0, 1, 10, 50]
    raw = {"nvme": defaultdict(dict), "s3_30ms": defaultdict(dict)}
    for line in (v2_dir / "iceberg_deletes.txt").read_text().splitlines():
        if not line.startswith("iceberg_del "):
            continue
        tok = _kv_tokens(line)
        raw[tok["store"]][tok["reader"]][int(tok["delete_pct"])] = {
            "ms": round(positive(float(tok["median_ms"])), 3),
            "gets": int(tok["gets"]),
            "bytes": int(tok["bytes"]),
            "rows": int(tok["rows"]),
        }
    stores = {}
    for store in ("nvme", "s3_30ms"):
        stores[store] = {}
        for reader in ("scandal-iceberg", "native-post-filter"):
            by_pct = raw[store][reader]
            require(set(by_pct) == set(delete_pcts), f"incomplete iceberg_deletes {store} {reader}")
            stores[store][reader] = [by_pct[p] for p in delete_pcts]
    return {
        "source": f"{V2_REL}/iceberg_deletes.txt",
        "dataset_id": "iceberg_deletes",
        "delete_pcts": delete_pcts,
        "stores": stores,
    }


def _parse_runtime(v2_dir):
    queries = []
    rows = []
    in_table = False
    for line in (v2_dir / "runtime.txt").read_text().splitlines():
        m = re.search(r"Concurrent queries \(\d+\): \[([^\]]+)\]", line)
        if m:
            queries = [_h_query(q.strip()) for q in m[1].split(",")]
            continue
        if line.startswith("mode"):
            in_table = True
            continue
        if in_table:
            if line.startswith("-"):
                continue
            if not line.strip():
                in_table = False
                continue
            parts = [p.strip() for p in line.split("|")]
            require(len(parts) == 8, f"unexpected runtime row: {line}")
            rows.append({
                "mode": parts[0],
                "med_ms": round(positive(float(parts[1])), 3),
                "min_ms": round(positive(float(parts[2])), 3),
                "pool_pk_mib": round(_parse_size_mib(parts[3]), 3),
                "seg_pk_mib": None if parts[4] == "-" else round(_parse_size_mib(parts[4]), 3),
                "rss_pk_mib": round(_parse_size_mib(parts[5]), 3),
                "rss_delta_mib": round(_parse_size_mib(parts[6]), 3),
            })
    require(queries and len(rows) == 6, "incomplete runtime.txt")
    return {
        "source": f"{V2_REL}/runtime.txt",
        "queries": queries,
        "rows": rows,
    }


def _parse_kv_cache(v2_dir):
    rows = []
    for line in (v2_dir / "kv_cache.txt").read_text().splitlines():
        if "|" not in line or line.startswith(("workload", "-")):
            continue
        parts = [p.strip() for p in line.split("|")]
        require(len(parts) == 9, f"unexpected kv_cache row: {line}")
        rows.append({
            "workload": parts[0],
            "format": parts[1],
            "mode": parts[2],
            "med_ms": round(positive(float(parts[3])), 3),
            "gets": int(parts[4]),
            "read_mib": round(float(parts[5]), 3),
            "kv_hits": int(parts[6]),
            "kv_writes": int(parts[7]),
        })
    require(rows, "empty kv_cache.txt")
    return {
        "source": f"{V2_REL}/kv_cache.txt",
        "rows": rows,
    }


def build(archive, docs_dir=DOCS):
    """Build the full `window.scanBenchmarksV2` payload from published results and v2 raw artifacts."""
    v2_dir = docs_dir / V2_REL
    manifest = verify_manifest(v2_dir)
    datasets = json.loads((v2_dir / "dataset_sizes.json").read_text())

    latency_sweep = _parse_latency_sweep(v2_dir)
    cold_nvme = _parse_cold_nvme(v2_dir)
    duckdb_s3_5way = _parse_duckdb_s3_5way(v2_dir)

    pinned = _parse_pinned_cores(docs_dir, v2_dir)
    layout_rg = _parse_layout_rg(v2_dir, archive["sql"]["local"])
    wide_schema = _parse_wide_schema(v2_dir)
    memory_budget = _parse_memory_budget(v2_dir)

    selectivity_sweep = _parse_selectivity_sweep(v2_dir)
    hippodrome = _parse_hippodrome(v2_dir)
    pushdowns = _parse_optimizer_rules(v2_dir)
    nested_s3 = _parse_nested_s3(v2_dir)
    lsm_compaction = _parse_lsm_compaction(v2_dir, archive["merge"])
    probes = _parse_probes_v2(v2_dir)
    iceberg_deletes = _parse_iceberg_deletes(v2_dir)

    concurrent = _parse_runtime(v2_dir)
    kv_cache = _parse_kv_cache(v2_dir)

    return {
        "meta": {
            "date": manifest["date"],
            "hardware": manifest["label"],
            "revision": manifest["base_revision"],
            "source_dir": V2_REL,
            "manifest": f"{V2_REL}/manifest.json",
        },
        "datasets": datasets,
        "storage": {
            "latency_sweep": latency_sweep,
            "cold_nvme": cold_nvme,
            "duckdb_s3_5way": duckdb_s3_5way,
        },
        "scaling": {
            "pinned_cores": pinned,
            "layout_rg": layout_rg,
            "wide_schema": wide_schema,
            "memory_budget": memory_budget,
        },
        "primitives": {
            "selectivity_sweep": selectivity_sweep,
            "hippodrome": hippodrome,
            "pushdowns": pushdowns,
            "nested_s3": nested_s3,
            "lsm_compaction": lsm_compaction,
            "probes": probes,
            "iceberg_deletes": iceberg_deletes,
        },
        "runtime": {
            "concurrent": concurrent,
            "kv_cache": kv_cache,
        },
    }
