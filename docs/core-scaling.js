// The pinned study is independent of the configured-worker sweep. Keep file:// support.
(() => {
  "use strict";
  const root = document.querySelector("#core-sweep .core-view");
  const host = root.querySelector('[name="host"]');
  const format = root.querySelector('[name="format"]');
  const query = root.querySelector('[name="query"]');
  const inspect = root.querySelector('[name="cores"]');
  const buttons = root.querySelectorAll("button");
  const chart = root.querySelector("svg");
  const body = root.querySelector("tbody");
  const note = root.querySelector("#core-note");
  const left = 56, right = 18, top = 28, bottom = 50;
  let metric = "speed";
  let cores, lines;

  function selectPoint(i) {
    inspect.selectedIndex = i;
    const x = chart.querySelectorAll(".core-tick")[i].getAttribute("x");
    const cursor = chart.querySelector(".core-cursor");
    cursor.setAttribute("x1", x);
    cursor.setAttribute("x2", x);
    for (const circle of chart.querySelectorAll("circle")) {
      circle.setAttribute("r", circle.getAttribute("cx") === x ? 4.5 : 2.8);
    }
    lines.forEach(({ times, gains }, j) => {
      body.rows[j].cells[1].textContent = times[i].toFixed(2) + " ms";
      body.rows[j].cells[2].textContent = gains[i].toFixed(2) + "×";
    });
  }

  function draw() {
    const width = chart.clientWidth, height = chart.clientHeight;
    const speed = metric === "speed";
    const peak = Math.max(...lines.flatMap(line => line.times));
    const unit = 10 ** Math.floor(Math.log10(peak / 4));
    const step = speed ? 4 : Math.ceil(peak / (4 * unit)) * unit;
    const x = n => left + (width - left - right) * (n - 1) / (cores.at(-1) - 1);
    const y = v => height - bottom - (height - bottom - top) * v / (4 * step);
    const label = speed ? "Speedup vs. 1 core" : query.value === "SF10" ? "Sum of medians (ms)" : "Median time (ms)";
    chart.setAttribute("aria-label", [host.selectedOptions[0].text, format.selectedOptions[0].text,
      query.selectedOptions[0].text, label, "by physical core count"].join(", "));
    chart.innerHTML = `
      <text x="0" y="13">${label}</text>
      ${[0, 1, 2, 3, 4].map(i => `
        <line class="core-grid" x1="${left}" x2="${width - right}" y1="${y(i * step)}" y2="${y(i * step)}"/>
        <text x="${left - 10}" y="${y(i * step) + 4}" text-anchor="end">${i * step}${speed ? "×" : ""}</text>`).join("")}
      ${cores.map(n => `<text class="core-tick" x="${x(n)}" y="${height - 30}" text-anchor="middle">${n}</text>`).join("")}
      <text x="${x(8.5)}" y="${height - 6}" text-anchor="middle">Physical cores</text>
      ${speed ? `<path class="core-linear" d="M${x(1)},${y(1)} L${x(16)},${y(16)}"/>
        <text x="${x(16)}" y="13" text-anchor="end">Linear</text>` : ""}
      <line class="core-cursor" y1="${top}" y2="${y(0)}"/>
      ${lines.slice().reverse().map(line => {
        const values = speed ? line.gains : line.times;
        return `<g class="core-${line.id}">
          <polyline points="${cores.map((n, i) => x(n) + "," + y(values[i])).join(" ")}"/>
          ${cores.map((n, i) => `<circle cx="${x(n)}" cy="${y(values[i])}"/>`).join("")}
        </g>`;
      }).join("")}`;
    selectPoint(inspect.selectedIndex);
  }

  function refresh() {
    const duck = host.value === "duck";
    const data = window.scanCoreScaling[host.value + "-" + format.value];
    for (const option of query.options) option.disabled = !data[option.value];
    if (!data[query.value]) query.value = "CB-Q2";
    const panel = data[query.value];
    cores = panel.cores;
    const selected = Number(inspect.value);
    inspect.replaceChildren(...cores.map(n => new Option(n + (n === 1 ? " core" : " cores"), n)));
    inspect.value = cores.includes(selected) ? selected : cores.at(-1);
    const names = {
      combined: "ScanDAL · combined",
      bcf54763: duck ? "ScanDAL · original" : "ScanDAL",
      native: format.value === "pq" ? "Native Parquet" : "Vortex v1",
    };
    lines = Object.keys(names).filter(key => panel[key]).map(key => {
      const times = panel[key];
      return { id: key === "bcf54763" && duck ? "original" : key === "native" ? "native" : "scan",
        name: names[key], times, gains: times.map(ms => times[0] / ms) };
    });
    body.innerHTML = lines.map(line => `<tr class="core-${line.id}">
      <th scope="row"><span class="core-key"></span>${line.name}</th><td></td><td></td></tr>`).join("");
    note.textContent = duck
      ? "Combined includes #329 and #330. Original uses bcf54763." +
        (query.value === "CB-Q23" ? " Q23 shows the four core counts measured in both runs." : "")
      : "DataFusion was measured only on the original revision, bcf54763.";
    draw();
  }

  host.onchange = format.onchange = query.onchange = refresh;
  inspect.onchange = () => selectPoint(inspect.selectedIndex);
  for (const button of buttons) button.onclick = () => {
    metric = button.value;
    for (const b of buttons) b.setAttribute("aria-pressed", b === button);
    draw();
  };
  function inspectAt(event) {
    const box = chart.getBoundingClientRect();
    const n = 1 + (event.clientX - box.left - left) * (cores.at(-1) - 1) / (box.width - left - right);
    const nearest = cores.reduce((a, b) => Math.abs(b - n) < Math.abs(a - n) ? b : a);
    if (nearest !== Number(inspect.value)) selectPoint(cores.indexOf(nearest));
  }
  chart.onpointermove = chart.onpointerdown = inspectAt;
  root.hidden = false;
  refresh();
  new ResizeObserver(draw).observe(chart);
})();
