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
    line="#8b949e",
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


def figure(w: int, h: int, title: str, desc: str, t: Theme) -> list[str]:
    """Open a figure with a transparent background and one arrow marker."""
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" role="img" aria-labelledby="t d">',
        f'<title id="t">{esc(title)}</title>',
        f'<desc id="d">{esc(desc)}</desc>',
        '<defs><marker id="arr" viewBox="0 0 10 10" refX="8" refY="5" '
        'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        f'<path d="M 1 1 L 9 5 L 1 9 z" fill="{t.line}"/></marker></defs>',
    ]


def box(x: float, y: float, w: float, h: float, fill: str, stroke: str, dash: str = "") -> str:
    extra = f' stroke-dasharray="{dash}"' if dash else ""
    return (
        f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="4" '
        f'fill="{fill}" stroke="{stroke}"{extra}/>'
    )


def arrow(x1: float, y1: float, x2: float, y2: float, t: Theme) -> str:
    return (
        f'<line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" '
        f'stroke="{t.line}" stroke-width="1.6" marker-end="url(#arr)"/>'
    )


def render_misaligned_pages(t: Theme) -> str:
    w, h = 760, 270
    p = figure(
        w, h, "Pages that cross stretches",
        "Rows 0 to 40,000 of three columns. The filter on status keeps rows near 5,000, 17,000 "
        "and 23,000. The customer page of rows 14,000 to 28,000 crosses both stretches and is decoded "
        "once for rows of both. The last customer page and the last amount page hold no surviving rows "
        "and are not decoded.", t,
    )
    left, width = 110, 620

    def x(row: int) -> float:
        return left + width * row / 40_000

    for row in (0, 14_000, 20_000, 28_000, 30_000, 40_000):
        shift = -12 if row == 28_000 else 12 if row == 30_000 else 0
        p.append(txt(x(row) + shift, 14, f"{row:,}", size=10.5, fill=t.muted, anchor="middle", mono=True))
    kept = [(4_600, 1_000), (16_600, 1_000), (22_600, 1_000)]
    p.append(
        f'<line x1="{x(20_000):.1f}" y1="22" x2="{x(20_000):.1f}" y2="232" stroke="{t.muted}" '
        'stroke-width="1" stroke-dasharray="2 3"/>'
    )
    for start, count in kept:
        p.append(
            f'<rect x="{x(start):.1f}" y="24" width="{x(count) - left:.1f}" height="206" '
            f'fill="{t.accent}" fill-opacity="0.16"/>'
        )
    tracks = [
        ("status", 30, [(0, 20_000, "stretch 1", 1), (20_000, 40_000, "stretch 2", 1)]),
        ("customer", 100, [
            (0, 14_000, "decoded after stretch 1", 1), (14_000, 28_000, "decoded after 1 and 2", 2),
            (28_000, 40_000, "not decoded", 0),
        ]),
        ("amount", 170, [(0, 30_000, "decoded after stretches 1 and 2", 2), (30_000, 40_000, "not decoded", 0)]),
    ]
    for name, y, pages in tracks:
        p.append(txt(left - 14, y + 20, name, size=13, weight=600, fill=t.ink, anchor="end", mono=True))
        role = "filter" if name == "status" else "returned"
        p.append(txt(left - 14, y + 36, role, size=11.5, fill=t.muted, anchor="end"))
        for start, end, label, kind in pages:
            fill, stroke, ink, dash = [
                ("none", t.line, t.muted, "4 3"),
                (t.card, t.card_border, t.ink, ""),
                (t.accent_soft, t.accent_border, t.accent, ""),
            ][kind]
            px, pw = x(start) + 1.5, x(end) - x(start) - 3
            p.append(box(px, y, pw, 44, fill, stroke, dash).replace("/>", ' fill-opacity="0.75"/>'))
            p.append(txt(px + pw / 2, y + 27, label, size=12, fill=ink, anchor="middle", max_width=pw))
    p.append(f'<rect x="{left}" y="246" width="16" height="12" fill="{t.accent}" fill-opacity="0.16"/>')
    p.append(txt(left + 24, 256, "rows that pass the filter on status. Each box is a page, and only these rows of it are kept.", size=11.5, fill=t.muted))
    p.append("</svg>")
    return "\n".join(p) + "\n"


def render_staying_encoded(t: Theme) -> str:
    w, h = 760, 312
    p = figure(
        w, h, "A query on the codes of a dictionary",
        "The dictionary of status has five entries. LIKE and lower run once per entry. The codes of the "
        "rows select the two matching entries, amounts are added into one sum per code, and two partial "
        "groups leave the scan.", t,
    )
    # The dictionary with what is computed for each entry
    p.append(txt(20, 20, "Once per entry", size=13, weight=700, fill=t.ink))
    columns = [("code", 20, 50), ("entry", 70, 100), ("LIKE 'Ref%'", 170, 100), ("lower", 270, 100)]
    for label, cx, cw in columns:
        p.append(txt(cx + 8, 46, label, size=11.5, fill=t.muted, mono=label != "entry" and label != "code", max_width=cw + 4))
    entries = ["Paid", "Refunded", "Pending", "Refused", "Shipped"]
    for i, entry in enumerate(entries):
        y, hit = 54 + i * 26, entry.startswith("Ref")
        p.append(box(20, y, 350, 24, t.accent_soft if hit else t.card, t.accent_border if hit else t.card_border))
        ink = t.accent if hit else t.muted
        for value, cx in ((str(i), 28), (entry, 78), ("yes" if hit else "no", 178), (entry.lower(), 278)):
            p.append(txt(cx, y + 16.5, value, size=12, fill=ink, mono=True))
    # The rows
    p.append(txt(20, 220, "Once per row", size=13, weight=700, fill=t.ink))
    codes = [0, 1, 0, 4, 3, 1, 2, 0, 1]
    for name, y, values in (("status", 232, codes), ("amount", 262, [70, 20, 15, 40, 35, 10, 90, 25, 60])):
        p.append(txt(72, y + 17, name, size=11.5, fill=t.muted, anchor="end", mono=True))
        for i, value in enumerate(values):
            hit = codes[i] in (1, 3)
            p.append(box(80 + i * 32, y, 30, 24, t.accent_soft if hit else t.card, t.accent_border if hit else t.card_border))
            p.append(txt(95 + i * 32, y + 16.5, str(value) if hit or name == "status" else "", size=12, fill=t.accent if hit else t.muted, anchor="middle", mono=True))
    # One sum per code
    p.append(txt(450, 20, "One sum per code", size=13, weight=700, fill=t.ink))
    for i, total in enumerate(["", "90", "", "35", ""]):
        y = 54 + i * 26
        fill, stroke = (t.accent_soft, t.accent_border) if total else (t.card, t.card_border)
        p.append(txt(446, y + 16.5, str(i), size=12, fill=t.accent if total else t.muted, anchor="end", mono=True))
        p.append(box(454, y, 76, 24, fill, stroke))
        p.append(txt(520, y + 16.5, total, size=12, fill=t.accent, anchor="end", mono=True))
    # What leaves the scan
    p.append(txt(600, 20, "Partial groups", size=13, weight=700, fill=t.ink))
    p.append(txt(608, 46, "lower", size=11.5, fill=t.muted, mono=True))
    p.append(txt(732, 46, "sum", size=11.5, fill=t.muted, anchor="end", mono=True))
    for y, name, total in ((80, "refunded", "90"), (132, "refused", "35")):
        p.append(box(600, y, 140, 24, t.accent_soft, t.accent_border))
        p.append(txt(608, y + 16.5, name, size=12, fill=t.accent, mono=True))
        p.append(txt(732, y + 16.5, total, size=12, fill=t.accent, anchor="end", mono=True))
        p.append(arrow(534, y + 12, 594, y + 12, t))
    p.append(
        f'<path d="M 372 254 C 430 254, 492 250, 492 192" fill="none" stroke="{t.line}" '
        'stroke-width="1.6" marker-end="url(#arr)"/>'
    )
    p.append(txt(508, 236, "each passing row adds its amount", size=11.5, fill=t.muted))
    p.append(txt(508, 252, "to the sum of its code", size=11.5, fill=t.muted))
    p.append(txt(20, 304, "Nine rows of a larger batch. Shaded: entries and rows that pass the filter. Other amounts aren't needed.", size=11.5, fill=t.muted))
    p.append("</svg>")
    return "\n".join(p) + "\n"


def render_architecture(t: Theme) -> str:
    w, h = 760, 450
    p = figure(
        w, h, "ScanDAL between an engine and its files",
        "The host hands ScanDAL a query and the bytes it asked for, and gets read requests and batches "
        "back. Formats hand over plans, statistics and decoders. Inside ScanDAL the evidence passes "
        "undecided rows to the cost model, which passes the next task to a worker. Tasks return verdicts "
        "to the evidence, and timings and selectivity to the cost model.", t,
    )
    out = "out"
    p[3] += (
        f'<defs><marker id="{out}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" '
        f'orient="auto-start-reverse"><path d="M 1 1 L 9 5 L 1 9 z" fill="{t.accent}"/></marker></defs>'
    )

    def chips(x: float, y: float, labels: list[tuple[str, float]]) -> None:
        for label, cw in labels:
            p.append(box(x, y, cw, 26, t.subcard, t.subcard_border))
            p.append(txt(x + cw / 2, y + 17.5, label, size=12, fill=t.ink, anchor="middle", max_width=cw))
            x += cw + 8

    def path(points: str, color: str = "", marker: str = "arr") -> str:
        return (
            f'<path d="{points}" fill="none" stroke="{color or t.line}" stroke-width="1.6" '
            f'marker-end="url(#{marker})"/>'
        )

    p.append(box(10, 10, 740, 62, t.card, t.card_border))
    p.append(txt(24, 35, "Host", size=14, weight=700, fill=t.ink))
    p.append(txt(24, 54, "threads run the tasks", size=11.5, fill=t.muted))
    chips(170, 28, [("DataFusion", 80), ("DuckDB", 62), ("Polars", 56), ("your engine", 84)])
    p.append(txt(556, 45, "reads from", size=12, fill=t.muted, anchor="end", max_width=70))
    chips(566, 28, [("local files", 78), ("object stores", 90)])

    for x, label, outward in (
        (109, "query, runtime filters", False), (380, "batches", True),
        (590, "read requests", True), (700, "bytes", False),
    ):
        ink = t.accent if outward else t.ink
        if outward:
            p.append(path(f"M {x} 126 V 77", t.accent, out))
        else:
            p.append(path(f"M {x} 74 V 123"))
        p.append(txt(x + 9, 104, label, size=12, fill=ink))

    p.append(box(10, 128, 740, 194, t.core_bg, t.core_border))
    p.append(txt(24, 152, "ScanDAL", size=14, weight=700, fill=t.core_ink))
    steps = [
        (24, "Evidence", ["each row is in, out or", "maybe, per condition"]),
        (295, "Cost model", ["index or whole column?", "which filter first?"]),
        (566, "Tasks", ["request bytes, decode,", "test, aggregate"]),
    ]
    for x, name, lines in steps:
        p.append(box(x, 166, 170, 76, t.core_item_bg, t.core_item_border))
        p.append(txt(x + 14, 189, name, size=13.5, weight=700, fill=t.core_ink))
        for i, line in enumerate(lines):
            p.append(txt(x + 14, 209 + i * 17, line, size=12, fill=t.core_muted, max_width=156))
    for x, label in ((196, "undecided rows"), (467, "next task")):
        p.append(path(f"M {x} 204 H {x + 95}"))
        p.append(txt(x + 47, 196, label, size=11.5, fill=t.core_muted, anchor="middle", max_width=97))
    p.append(path("M 606 244 V 272 H 380 V 247"))
    p.append(txt(493, 266, "time taken, rows kept", size=11.5, fill=t.core_muted, anchor="middle"))
    p.append(path("M 696 244 V 304 H 109 V 247"))
    p.append(txt(402, 298, "verdicts on the rows tested", size=11.5, fill=t.core_muted, anchor="middle"))

    p.append(path("M 380 376 V 327"))
    p.append(txt(389, 356, "plan, statistics, decoders", size=12, fill=t.ink))
    p.append(box(10, 378, 740, 62, t.card, t.card_border))
    p.append(txt(24, 403, "Formats", size=14, weight=700, fill=t.ink))
    p.append(txt(24, 422, "no I/O, no threads", size=11.5, fill=t.muted))
    p.append(txt(172, 413, "files", size=12, fill=t.muted, anchor="end", max_width=40))
    chips(180, 396, [("Parquet", 54), ("Vortex", 50), ("Lance", 46), ("DuckDB", 54), ("Arrow", 46)])
    p.append(txt(566, 413, "tables of files", size=12, fill=t.muted, anchor="end", max_width=110))
    chips(580, 396, [("Iceberg", 56), ("Delta", 44), ("Lance", 46)])
    p.append("</svg>")
    return "\n".join(p) + "\n"


def render_tightening_cutoff(t: Theme) -> str:
    w, h = 760, 330
    p = figure(
        w, h, "Verdicts when a cutoff tightens",
        "Five pages with the smallest and largest amount in each, judged for amount >= 440 and again for "
        "amount >= 950. Page 1 stays out and page 2 stays maybe. Of the three pages that were in, page 3 "
        "becomes out, page 4 becomes maybe and page 5 is in again. Pages that were out aren't judged again.", t,
    )
    pages = [(80, 380), (200, 1_050), (500, 880), (480, 1_180), (980, 1_300)]
    colors = {
        "out": ("none", t.line, t.muted, "4 3"),
        "maybe": (t.card, t.card_border, t.ink, ""),
        "in": (t.accent_soft, t.accent_border, t.accent, ""),
    }

    def y(amount: int) -> float:
        return 244 - 196 * amount / 1_400

    for left, cutoff, version in ((50, 440, "first"), (420, 950, "later")):
        p.append(txt(left, 20, f"{version} cutoff: amount >= {cutoff}", size=13, weight=600, fill=t.ink, mono=True))
        for i, (low, high) in enumerate(pages):
            verdict = "out" if high < cutoff else "in" if low >= cutoff else "maybe"
            fill, stroke, ink, dash = colors[verdict]
            x = left + 14 + i * 60
            p.append(box(x, y(high), 40, y(low) - y(high), fill, stroke, dash))
            p.append(txt(x + 20, 264, str(i + 1), size=11.5, fill=t.muted, anchor="middle", mono=True))
            p.append(txt(x + 20, 284, verdict, size=12, weight=600, fill=ink, anchor="middle", mono=True))
        p.append(
            f'<line x1="{left}" y1="{y(cutoff):.1f}" x2="{left + 312}" y2="{y(cutoff):.1f}" '
            f'stroke="{t.warn}" stroke-width="1.6"/>'
        )
    p.append(txt(40, 264, "page", size=11.5, fill=t.muted, anchor="end"))
    p.append(txt(50, 318, "Bars run from the smallest to the largest value of a page without nulls.", size=11.5, fill=t.muted))
    p.append(txt(454, 304, "final", size=11.5, fill=t.muted, anchor="middle"))
    p.append(txt(514, 304, "undecided", size=11.5, fill=t.muted, anchor="middle"))
    p.append(f'<path d="M 556 292 V 297 H 716 V 292" fill="none" stroke="{t.line}" stroke-width="1.2"/>')
    p.append(txt(634, 312, "were in, judged again", size=11.5, fill=t.muted, anchor="middle"))
    p.append("</svg>")
    return "\n".join(p) + "\n"


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    outputs = [
        ("architecture-light.svg", render_architecture(LIGHT)),
        ("architecture-dark.svg", render_architecture(DARK)),
        ("tightening-cutoff-light.svg", render_tightening_cutoff(LIGHT)),
        ("tightening-cutoff-dark.svg", render_tightening_cutoff(DARK)),
        ("misaligned-pages-light.svg", render_misaligned_pages(LIGHT)),
        ("misaligned-pages-dark.svg", render_misaligned_pages(DARK)),
        ("staying-encoded-light.svg", render_staying_encoded(LIGHT)),
        ("staying-encoded-dark.svg", render_staying_encoded(DARK)),
    ]
    for filename, svg in outputs:
        # Validate XML well-formedness
        ET.fromstring(svg)
        path = OUT_DIR / filename
        path.write_text(svg, encoding="utf-8")
        print(f"wrote {path} ({len(svg)} bytes)")


if __name__ == "__main__":
    main()
