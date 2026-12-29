#!/usr/bin/env python3
"""Generate light and dark SVG diagrams for docs/assets/.

Run from the repository root:
    python3 docs/assets/generate.py
"""

from __future__ import annotations

import html
import pathlib
import xml.etree.ElementTree as ET
from dataclasses import dataclass

OUT_DIR = pathlib.Path(__file__).resolve().parent

SANS = "system-ui, -apple-system, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, 'SF Mono', Menlo, Consolas, 'Liberation Mono', monospace"


@dataclass(frozen=True)
class Theme:
    name: str
    bg: str
    border: str
    card: str
    card_border: str
    subcard: str
    subcard_border: str
    ink: str
    muted: str
    accent: str
    accent_soft: str
    accent_border: str
    core_bg: str
    core_border: str
    core_item_bg: str
    core_item_border: str
    core_ink: str
    core_muted: str
    warn: str
    warn_soft: str
    warn_border: str
    teal: str
    teal_soft: str
    teal_border: str
    green: str
    green_soft: str
    green_border: str
    line: str


LIGHT = Theme(
    name="light",
    bg="#ffffff",
    border="#e2e8f0",
    card="#f8fafc",
    card_border="#cbd5e1",
    subcard="#ffffff",
    subcard_border="#cbd5e1",
    ink="#0f172a",
    muted="#475569",
    accent="#1d4ed8",
    accent_soft="#eff6ff",
    accent_border="#93c5fd",
    core_bg="#1e293b",
    core_border="#0f172a",
    core_item_bg="#293548",
    core_item_border="#475569",
    core_ink="#f8fafc",
    core_muted="#cbd5e1",
    warn="#c2410c",
    warn_soft="#fff7ed",
    warn_border="#fdba74",
    teal="#0f766e",
    teal_soft="#f0fdfa",
    teal_border="#5eead4",
    green="#15803d",
    green_soft="#f0fdf4",
    green_border="#86efac",
    line="#94a3b8",
)

DARK = Theme(
    name="dark",
    bg="#0d1117",
    border="#30363d",
    card="#161b22",
    card_border="#30363d",
    subcard="#0d1117",
    subcard_border="#30363d",
    ink="#e6edf3",
    muted="#8b949e",
    accent="#58a6ff",
    accent_soft="#13233a",
    accent_border="#1f6feb",
    core_bg="#13233a",
    core_border="#388bfd",
    core_item_bg="#0d1929",
    core_item_border="#264b77",
    core_ink="#f0f6fc",
    core_muted="#a5c4e8",
    warn="#f0883e",
    warn_soft="#2a1a10",
    warn_border="#9e4c1a",
    teal="#2dd4bf",
    teal_soft="#0f2926",
    teal_border="#1f6d64",
    green="#3fb950",
    green_soft="#102918",
    green_border="#238636",
    line="#484f58",
)


def esc(text: str) -> str:
    return html.escape(text, quote=True)


def check_text_fit(text: str, font_size: float, max_width: float, mono: bool = False) -> None:
    """Conservative text-width check so labels never clip or overflow their containers."""
    factor = 0.62 if mono else 0.56
    est = len(text) * font_size * factor
    if est > max_width:
        raise ValueError(
            f"Text {text!r} (est {est:.1f}px at {font_size}px) exceeds box width {max_width:.1f}px"
        )


def txt(
    x: float,
    y: float,
    text: str,
    *,
    size: float = 13,
    weight: int = 400,
    fill: str,
    anchor: str = "start",
    mono: bool = False,
    max_width: float | None = None,
    letter_spacing: float | None = None,
) -> str:
    if max_width is not None:
        check_text_fit(text, size, max_width, mono=mono)
    fam = MONO if mono else SANS
    extra = f' letter-spacing="{letter_spacing}"' if letter_spacing is not None else ""
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-family="{fam}" '
        f'font-size="{size}" font-weight="{weight}" fill="{fill}" '
        f'text-anchor="{anchor}"{extra}>{esc(text)}</text>'
    )


def render_architecture(t: Theme) -> str:
    w, h = 1180, 628
    p: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" role="img" aria-labelledby="t d">',
        '<title id="t">ScanDAL architecture: N + M columnar scanning</title>',
        '<desc id="d">Comparison of N by M bespoke readers against ScanDAL\'s N + M '
        "sans-I/O scan core connecting DataFusion, DuckDB, Python Polars, and custom Rust hosts to "
        "Delta Lake, Iceberg, Lance tables, Parquet, Vortex, Lance files, Arrow IPC, DuckDB files, "
        "and custom formats.</desc>",
        "<defs>",
        f'<marker id="arr-accent" viewBox="0 0 10 10" refX="8" refY="5" '
        f'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        f'<path d="M 1 1 L 9 5 L 1 9 z" fill="{t.accent}"/></marker>',
        f'<marker id="arr-teal" viewBox="0 0 10 10" refX="8" refY="5" '
        f'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        f'<path d="M 1 1 L 9 5 L 1 9 z" fill="{t.teal}"/></marker>',
        "</defs>",
        # Outer canvas
        f'<rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="14" '
        f'fill="{t.bg}" stroke="{t.border}"/>',
        # Header
        txt(28, 36, "ScanDAL · THE SCANNING DATA ACCESS LAYER", size=11, weight=700,
            fill=t.accent, mono=True, letter_spacing=1.1),
        txt(28, 64, "One shared scan engine turns N × M readers into N + M adapters",
            size=20, weight=700, fill=t.ink, max_width=1100),
    ]

    # --- Left panel: N x M (Before) ---
    lx, ly, lw, lh = 28, 86, 224, 514
    p.append(
        f'<rect x="{lx}" y="{ly}" width="{lw}" height="{lh}" rx="12" '
        f'fill="{t.card}" stroke="{t.card_border}"/>'
    )
    p.append(
        f'<rect x="{lx + 16}" y="{ly + 16}" width="64" height="22" rx="11" '
        f'fill="{t.warn_soft}" stroke="{t.warn_border}"/>'
    )
    p.append(txt(lx + 48, ly + 31, "N × M", size=11, weight=700, fill=t.warn, anchor="middle", mono=True))
    p.append(txt(lx + 16, ly + 64, "Bespoke readers", size=15, weight=700, fill=t.ink, max_width=lw - 32))
    p.append(txt(lx + 16, ly + 83, "One implementation per pair", size=11.5, fill=t.muted, max_width=lw - 32))

    # Bipartite tangle
    e_nodes = [("DF", 204), ("DK", 254), ("...", 304)]
    f_nodes = [("PQ", 190), ("VX", 230), ("LN", 270), ("ICE", 310)]
    for _, ey in e_nodes:
        for _, fy in f_nodes:
            p.append(
                f'<path d="M {lx + 62} {ey + 12} C {lx + 112} {ey + 12}, '
                f'{lx + 112} {fy + 12}, {lx + 162} {fy + 12}" '
                f'fill="none" stroke="{t.warn}" stroke-opacity="0.48" stroke-width="1.4"/>'
            )
    for label, ey in e_nodes:
        p.append(
            f'<rect x="{lx + 18}" y="{ey}" width="44" height="24" rx="6" '
            f'fill="{t.subcard}" stroke="{t.subcard_border}"/>'
        )
        p.append(txt(lx + 40, ey + 16, label, size=10.5, weight=600, fill=t.ink, anchor="middle", mono=True))
    for label, fy in f_nodes:
        p.append(
            f'<rect x="{lx + 162}" y="{fy}" width="44" height="24" rx="6" '
            f'fill="{t.subcard}" stroke="{t.subcard_border}"/>'
        )
        p.append(txt(lx + 184, fy + 16, label, size=10.5, weight=600, fill=t.ink, anchor="middle", mono=True))

    p.append(f'<line x1="{lx + 16}" y1="364" x2="{lx + lw - 16}" y2="364" stroke="{t.card_border}"/>')
    for i, line in enumerate([
        "Pruning, predicate order,",
        "late materialization, I/O",
        "coalescing, and caching get",
        "rebuilt per pair — or",
        "skipped on secondary",
        "formats.",
    ]):
        p.append(txt(lx + 16, 390 + i * 20, line, size=12, fill=t.muted, max_width=lw - 32))

    # Transition arrow
    p.append(f'<circle cx="272" cy="343" r="14" fill="{t.subcard}" stroke="{t.card_border}"/>')
    p.append(
        f'<path d="M 268 337 L 275 343 L 268 349" fill="none" stroke="{t.accent}" '
        f'stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/>'
    )

    # --- Right panel: N + M (ScanDAL) ---
    rx, ry, rw, rh = 292, 86, 860, 514
    p.append(
        f'<rect x="{rx}" y="{ry}" width="{rw}" height="{rh}" rx="12" '
        f'fill="{t.card}" stroke="{t.card_border}"/>'
    )
    p.append(
        f'<rect x="{rx + 18}" y="{ry + 16}" width="64" height="22" rx="11" '
        f'fill="{t.accent_soft}" stroke="{t.accent_border}"/>'
    )
    p.append(txt(rx + 50, ry + 31, "N + M", size=11, weight=700, fill=t.accent, anchor="middle", mono=True))
    p.append(
        txt(rx + 94, ry + 32,
            "One sans-I/O scan core shared across query engines, table formats, and file formats",
            size=13, weight=600, fill=t.ink, max_width=rw - 114)
    )

    # Column 1: Hosts (N)
    hx, hw = rx + 18, 210
    p.append(txt(hx, ry + 66, "Hosts (N)", size=13.5, weight=700, fill=t.ink))
    p.append(txt(hx, ry + 83, "Workers, I/O, pushdowns", size=11, fill=t.muted, mono=True))

    hosts = [
        ("Apache DataFusion", "scandal-datafusion", "SQL UDTFs, ScandalTable, rules", 190),
        ("DuckDB", "scandal-duckdb", "scandal_* scans & take", 280),
        ("Python Polars", "scandal-polars", "LazyFrame scan_* sources", 370),
        ("Custom Rust host", "Scan + Gather", "Any runtime or storage layer", 460),
    ]

    # Column 2: ScanDAL core
    cx, cy, cw, ch = hx + hw + 38, 188, 286, 356
    p.append(
        f'<rect x="{cx}" y="{cy}" width="{cw}" height="{ch}" rx="12" '
        f'fill="{t.core_bg}" stroke="{t.core_border}" stroke-width="1.5"/>'
    )
    p.append(txt(cx + 16, cy + 28, "ScanDAL Core (sans-I/O)", size=14, weight=700, fill=t.core_ink, max_width=cw - 32))
    p.append(txt(cx + 16, cy + 46, "scandal · scandal-core", size=10.5, fill=t.core_muted, mono=True, max_width=cw - 32))

    core_items = [
        ("Evidence lattice", "Zones, Bloom, dicts, sort, advice"),
        ("Time-based cost model", "Live Link, predicate order, read-ahead"),
        ("Pull-read scheduler", "Coalescing, cancel, steady roles"),
        ("Soft Memory & Store", "Shared budget + metadata cache"),
        ("Scan & Gather", "Streaming scans + random-access"),
    ]
    for idx, (title, sub) in enumerate(core_items):
        iy = cy + 64 + idx * 56
        p.append(
            f'<rect x="{cx + 14}" y="{iy}" width="{cw - 28}" height="48" rx="8" '
            f'fill="{t.core_item_bg}" stroke="{t.core_item_border}"/>'
        )
        p.append(txt(cx + 24, iy + 20, title, size=12, weight=600, fill=t.core_ink, max_width=cw - 48))
        p.append(txt(cx + 24, iy + 37, sub, size=10.5, fill=t.core_muted, max_width=cw - 48))

    # Draw host cards and connectors to core
    for title, crate, desc, hy in hosts:
        p.append(
            f'<rect x="{hx}" y="{hy}" width="{hw}" height="76" rx="9" '
            f'fill="{t.subcard}" stroke="{t.subcard_border}"/>'
        )
        p.append(txt(hx + 12, hy + 24, title, size=13, weight=600, fill=t.ink, max_width=hw - 24))
        p.append(txt(hx + 12, hy + 43, crate, size=10.5, fill=t.accent, mono=True, max_width=hw - 24))
        p.append(txt(hx + 12, hy + 61, desc, size=11, fill=t.muted, max_width=hw - 24))
        mid_y = hy + 38
        p.append(
            f'<path d="M {hx + hw} {mid_y} C {hx + hw + 18} {mid_y}, '
            f'{cx - 18} 366, {cx - 2} 366" fill="none" stroke="{t.accent}" '
            f'stroke-width="1.8" marker-end="url(#arr-accent)"/>'
        )

    # Column 3: Formats (M) — Table layers composing over File formats + DuckDB files
    fx, fw = cx + cw + 38, 252
    p.append(txt(fx, ry + 66, "Table & file formats (M)", size=13.5, weight=700, fill=t.ink))
    p.append(txt(fx, ry + 83, "Declarative Plan + pure Codec", size=11, fill=t.muted, mono=True))

    # Table formats box
    tx, ty, tw, th = fx, 178, fw, 192
    p.append(
        f'<rect x="{tx}" y="{ty}" width="{tw}" height="{th}" rx="10" '
        f'fill="{t.teal_soft}" stroke="{t.teal_border}" stroke-dasharray="5 3"/>'
    )
    p.append(txt(tx + 12, ty + 20, "TABLE FORMATS", size=10, weight=700, fill=t.teal, mono=True, letter_spacing=0.8))
    p.append(txt(tx + 12, ty + 36, "Compose over registered FileFormats", size=10.5, fill=t.muted, max_width=tw - 24))

    for idx, (tname, tsub) in enumerate([
        ("Delta Lake", "logs, checkpoints, deletion vectors"),
        ("Iceberg v2 / v3", "manifests, pruning, deletes & DVs"),
        ("Lance tables", "manifests, fragments, deletion bitmaps"),
    ]):
        by = ty + 46 + idx * 46
        p.append(
            f'<rect x="{tx + 10}" y="{by}" width="{tw - 20}" height="40" rx="6" '
            f'fill="{t.subcard}" stroke="{t.teal_border}"/>'
        )
        p.append(txt(tx + 18, by + 16, tname, size=11.5, weight=600, fill=t.ink, max_width=tw - 36))
        p.append(txt(tx + 18, by + 31, tsub, size=10, fill=t.muted, max_width=tw - 36))

    # Arrow from table formats down into file formats ("e.g. Vortex inside Iceberg")
    ax = tx + 68
    p.append(
        f'<line x1="{ax:.1f}" y1="{ty + th}" x2="{ax:.1f}" y2="{ty + th + 24}" '
        f'stroke="{t.teal}" stroke-width="1.8" marker-end="url(#arr-teal)"/>'
    )
    p.append(
        txt(ax + 10, ty + th + 16, "e.g. Vortex inside Iceberg",
            size=10.5, weight=600, fill=t.teal, max_width=tw - 78)
    )

    # File formats box
    ffx, ffy, ffw, ffh = fx, 396, fw, 124
    p.append(
        f'<rect x="{ffx}" y="{ffy}" width="{ffw}" height="{ffh}" rx="10" '
        f'fill="{t.subcard}" stroke="{t.subcard_border}"/>'
    )
    p.append(txt(ffx + 12, ffy + 20, "FILE FORMATS (Formats)", size=10, weight=700, fill=t.accent, mono=True, letter_spacing=0.6))

    pills = [
        ("Parquet", 0, 0),
        ("Vortex", 1, 0),
        ("Lance", 0, 1),
        ("Arrow IPC", 1, 1),
        ("Custom FileFormat", 0, 2),
    ]
    pw, ph = 108, 24
    for label, col, row in pills:
        px = ffx + 12 + col * (pw + 12)
        py = ffy + 30 + row * (ph + 7)
        wide = (pw * 2 + 12) if label == "Custom FileFormat" else pw
        dash = ' stroke-dasharray="4 3"' if label == "Custom FileFormat" else ""
        p.append(
            f'<rect x="{px}" y="{py}" width="{wide}" height="{ph}" rx="6" '
            f'fill="{t.card}" stroke="{t.card_border}"{dash}/>'
        )
        p.append(txt(px + wide / 2, py + 16, label, size=11.5, weight=600, fill=t.ink, anchor="middle"))

    # DuckDB files standalone box
    dx, dy, dw, dh = fx, 532, fw, 46
    p.append(
        f'<rect x="{dx}" y="{dy}" width="{dw}" height="{dh}" rx="9" '
        f'fill="{t.subcard}" stroke="{t.subcard_border}"/>'
    )
    p.append(txt(dx + 12, dy + 20, ".duckdb files", size=12.5, weight=600, fill=t.ink, max_width=dw - 24))
    p.append(txt(dx + 12, dy + 36, "Checkpointed flat tables", size=10.5, fill=t.muted, max_width=dw - 24))

    # Connectors from core to right column boxes
    for target_y in [274, 458, 555]:
        p.append(
            f'<path d="M {cx + cw} 366 C {cx + cw + 18} 366, '
            f'{fx - 18} {target_y}, {fx - 2} {target_y}" fill="none" stroke="{t.accent}" '
            f'stroke-width="1.8" marker-end="url(#arr-accent)"/>'
        )

    p.append("</svg>")
    return "\n".join(p) + "\n"


def render_evidence_lattice(t: Theme) -> str:
    w, h = 1140, 404
    p: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" role="img" aria-labelledby="t d">',
        '<title id="t">Evidence lattice and time-based cost model</title>',
        '<desc id="d">Flow showing zone maps, Bloom filters, dictionaries, sort order, '
        "and dynamic advice narrowing one evidence lattice priced in nanoseconds against "
        "live link measurements to drop rows, skip filters, or decode only unresolved work.</desc>",
        "<defs>",
        f'<marker id="arr-a" viewBox="0 0 10 10" refX="8" refY="5" '
        f'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        f'<path d="M 1 1 L 9 5 L 1 9 z" fill="{t.accent}"/></marker>',
        f'<marker id="arr-g" viewBox="0 0 10 10" refX="8" refY="5" '
        f'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        f'<path d="M 1 1 L 9 5 L 1 9 z" fill="{t.green}"/></marker>',
        f'<marker id="arr-w" viewBox="0 0 10 10" refX="8" refY="5" '
        f'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        f'<path d="M 1 1 L 9 5 L 1 9 z" fill="{t.warn}"/></marker>',
        "</defs>",
        f'<rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="14" '
        f'fill="{t.bg}" stroke="{t.border}"/>',
        txt(28, 36, "EVIDENCE LATTICE & TIME-BASED COST MODEL", size=11, weight=700,
            fill=t.accent, mono=True, letter_spacing=1.1),
        txt(28, 63, "Evidence arrives in any order, narrows what is possible, and prices what to read next",
            size=18.5, weight=700, fill=t.ink, max_width=1080),
    ]

    # Left: Evidence sources
    lx, lw = 28, 304
    p.append(txt(lx, 96, "1. Evidence sources (any order)", size=13, weight=700, fill=t.ink))
    sources = [
        ("Zone maps & page indexes", "min / max, null & NaN counts, exact sum"),
        ("Membership proofs", "Bloom filters, Murmur3 hash buckets"),
        ("Shared dictionaries", "ColumnPlan::dict entry tables & codes"),
        ("Sort order & indexes", "FieldOrder / Sorted, candidate sets"),
        ("Dynamic advice", "Join filter bounds, Top-N cutoffs"),
    ]
    cx, cy, cw, ch = 378, 108, 384, 268
    for i, (title, sub) in enumerate(sources):
        sy = 110 + i * 54
        p.append(
            f'<rect x="{lx}" y="{sy}" width="{lw}" height="46" rx="8" '
            f'fill="{t.card}" stroke="{t.card_border}"/>'
        )
        p.append(txt(lx + 12, sy + 19, title, size=12, weight=600, fill=t.ink, max_width=lw - 24))
        p.append(txt(lx + 12, sy + 36, sub, size=10.5, fill=t.muted, max_width=lw - 24))
        mid = sy + 23
        p.append(
            f'<path d="M {lx + lw} {mid} C {lx + lw + 20} {mid}, {cx - 22} 242, {cx - 2} 242" '
            f'fill="none" stroke="{t.accent}" stroke-width="1.5" marker-end="url(#arr-a)"/>'
        )

    # Center: Lattice + Cost Model
    p.append(
        f'<rect x="{cx}" y="{cy}" width="{cw}" height="{ch}" rx="12" '
        f'fill="{t.core_bg}" stroke="{t.core_border}" stroke-width="1.5"/>'
    )
    p.append(txt(cx + 16, cy + 28, "2. One lattice + one unit: time", size=14, weight=700, fill=t.core_ink, max_width=cw - 32))

    # Top inner box: Evidence lattice
    p.append(
        f'<rect x="{cx + 14}" y="{cy + 44}" width="{cw - 28}" height="100" rx="8" '
        f'fill="{t.core_item_bg}" stroke="{t.core_item_border}"/>'
    )
    p.append(txt(cx + 24, cy + 64, "Per-column Domain runs & 3-valued Truth", size=12, weight=600, fill=t.core_ink, max_width=cw - 48))
    for j, line in enumerate([
        "• Tracks bounds, NULL/NaN flags, and dicts",
        "• Meet only narrows remaining possibilities",
        "• Preserves SQL 3VL, validity, and deletes",
    ]):
        p.append(txt(cx + 24, cy + 84 + j * 18, line, size=11, fill=t.core_muted, max_width=cw - 48))

    # Bottom inner box: Cost model
    p.append(
        f'<rect x="{cx + 14}" y="{cy + 156}" width="{cw - 28}" height="98" rx="8" '
        f'fill="{t.core_item_bg}" stroke="{t.core_item_border}"/>'
    )
    p.append(txt(cx + 24, cy + 176, "Cost model (nanoseconds)", size=12, weight=600, fill=t.core_ink, max_width=cw - 48))
    for j, line in enumerate([
        "• Live Link fits latency & bandwidth online",
        "• Orders conjuncts; guards fallible tests",
        "• Prices evidence, refinement, & read-ahead",
    ]):
        p.append(txt(cx + 24, cy + 196 + j * 18, line, size=11, fill=t.core_muted, max_width=cw - 48))

    # Right: Outcomes per segment
    rx, rw = cx + cw + 46, 304
    p.append(txt(rx, 96, "3. Per-segment decision", size=13, weight=700, fill=t.ink))

    outcomes = [
        (
            "Proven FALSE (cannot pass)",
            ["Drop rows immediately.", "Withdraw pending reads; skip decode."],
            t.warn_soft, t.warn_border, t.warn, "arr-w", 110,
        ),
        (
            "Proven TRUE (must pass)",
            ["Skip exact filter evaluation.", "Start projection or fold exact stats."],
            t.green_soft, t.green_border, t.green, "arr-g", 204,
        ),
        (
            "Unresolved (still undecided)",
            ["Run cheapest next proof or exact test.", "Read-ahead if slack; decode after decision."],
            t.accent_soft, t.accent_border, t.accent, "arr-a", 298,
        ),
    ]
    for title, lines, bg, bd, fg, marker, oy in outcomes:
        oh = 78
        p.append(
            f'<rect x="{rx}" y="{oy}" width="{rw}" height="{oh}" rx="9" '
            f'fill="{bg}" stroke="{bd}" stroke-width="1.2"/>'
        )
        p.append(txt(rx + 12, oy + 24, title, size=12.5, weight=700, fill=fg, max_width=rw - 24))
        for k, line in enumerate(lines):
            p.append(txt(rx + 12, oy + 44 + k * 18, line, size=11, fill=t.ink, max_width=rw - 24))
        mid = oy + oh / 2
        p.append(
            f'<path d="M {cx + cw} 242 C {cx + cw + 22} 242, {rx - 22} {mid:.1f}, {rx - 2} {mid:.1f}" '
            f'fill="none" stroke="{fg}" stroke-width="1.8" marker-end="url(#{marker})"/>'
        )

    p.append("</svg>")
    return "\n".join(p) + "\n"


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    outputs = [
        ("architecture-light.svg", render_architecture(LIGHT)),
        ("architecture-dark.svg", render_architecture(DARK)),
        ("evidence-lattice-light.svg", render_evidence_lattice(LIGHT)),
        ("evidence-lattice-dark.svg", render_evidence_lattice(DARK)),
    ]
    for filename, svg in outputs:
        # Validate XML well-formedness
        ET.fromstring(svg)
        path = OUT_DIR / filename
        path.write_text(svg, encoding="utf-8")
        print(f"wrote {path} ({len(svg)} bytes)")


if __name__ == "__main__":
    main()
