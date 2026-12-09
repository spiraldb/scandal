// Layout-stability probe for the explainer figures (runs in a browser, not node).
// From any explainer page, in the devtools console or a browser-automation JS tool:
//   await (await import("./tools/hover-probe.js")).probe(["plan", "io"], { widths: [1280, 768, 375] })
// For each page and width it loads the page in a hidden same-origin iframe, then for every figure
// and every control state (each .seg button, each .btn) hovers every hover target and records the
// height of the figure and of each of its children. A figure passes when no hover changes any
// height (Δ = 0) and no .fig-readout overflows its box.
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function heights(fig) {
  const parts = { fig: fig.getBoundingClientRect().height };
  for (const c of fig.children) parts[c.className.split(" ")[0] || c.tagName.toLowerCase()] = c.getBoundingClientRect().height;
  return parts;
}

async function hoverAll(fig, W, track) {
  const targets = [...fig.querySelectorAll(".fig-stage [data-sel], .fig-stage rect, .fig-stage circle, .fig-stage path, .fig-stage g")];
  for (const t of targets) {
    const r = t.getBoundingClientRect();
    if (!r.width && !r.height) continue;
    const at = { clientX: r.x + r.width / 2, clientY: r.y + r.height / 2, pointerType: "mouse" };
    t.dispatchEvent(new W.PointerEvent("pointerenter", at));
    t.dispatchEvent(new W.PointerEvent("pointerover", { ...at, bubbles: true }));
    t.dispatchEvent(new W.PointerEvent("pointermove", { ...at, bubbles: true }));
    track();
  }
  const last = targets[targets.length - 1];
  if (last) last.dispatchEvent(new W.PointerEvent("pointerleave", { bubbles: true, pointerType: "mouse" }));
  track();
}

async function probePage(page, width) {
  const f = document.createElement("iframe");
  f.style.cssText = `position:fixed;left:0;top:0;width:${width}px;height:900px;opacity:0;pointer-events:none;border:0`;
  f.src = page + ".html";
  document.body.appendChild(f);
  await new Promise((r) => (f.onload = r));
  await sleep(1000);
  const d = f.contentDocument, W = f.contentWindow;
  const out = [];
  for (const fig of d.querySelectorAll("figure.fig")) {
    const base = heights(fig);
    const delta = {};
    let overflow = 0;
    const track = () => {
      const h = heights(fig);
      for (const k in h) delta[k] = Math.max(delta[k] || 0, Math.abs(h[k] - (base[k] ?? h[k])));
      const ro = fig.querySelector(".fig-readout");
      if (ro && ro.scrollHeight > ro.clientHeight + 1) overflow = Math.max(overflow, ro.scrollHeight - ro.clientHeight);
    };
    const controls = [null, ...fig.querySelectorAll(".fig-controls .seg button, .fig-controls .btn")];
    for (const c of controls) {
      if (c) { c.click(); await sleep(50); }
      await hoverAll(fig, W, track);
    }
    // Sliders: min, middle and max of each range input.
    for (const r of fig.querySelectorAll('.fig-controls input[type="range"]')) {
      const lo = Number(r.min || 0), hi = Number(r.max || 100);
      for (const v of [lo, (lo + hi) / 2, hi]) {
        r.value = String(v);
        r.dispatchEvent(new W.Event("input", { bubbles: true }));
        r.dispatchEvent(new W.Event("change", { bubbles: true }));
        await sleep(50);
        await hoverAll(fig, W, track);
      }
    }
    const bad = Object.entries(delta).filter(([, v]) => v > 0.5).map(([k, v]) => `${k}+${Math.round(v)}`);
    out.push({ page, width, fig: fig.id, ok: !bad.length && !overflow, grows: bad.join(" "), readoutOverflow: Math.round(overflow) });
  }
  f.remove();
  return out;
}

export async function probe(pages, { widths = [1280, 768, 375] } = {}) {
  const all = [];
  for (const p of pages) for (const w of widths) all.push(...(await probePage(p, w)));
  return all;
}
