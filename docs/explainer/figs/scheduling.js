// One input credit per physical request. The policy and units are explained
// alongside the controls in Scheduling I/O.
Fig.mount("fig-admit", function (ctx) {
  var inputs = Array.from(ctx.controls.querySelectorAll("input"));
  var order = Fig.seg(ctx.controls, function () { draw(); });
  var labels = ["Head", "Discovery", "Filter", "Payload", "Idle", "No slot"];
  var colors = ["is-series-1", "is-series-2", "is-series-3", "is-series-4", "is-muted", "is-track"];
  Fig.legend(ctx.root, labels.map(function (label, i) { return { label: label, cls: colors[i] }; }));
  function draw() {
    var v = inputs.map(function (input, i) {
      input.parentNode.querySelector("code").textContent = input.value + [" ms", " MiB/s", "", "", " MiB", "%"][i];
      return Number(input.value);
    });
    var limit = Math.min(v[2], v[4], order.value() === "ordered" ? 8 : 64);
    var discovery = Math.min(limit - 1, 8, Math.max(1, Math.ceil(v[0] * v[1] / 1000)));
    var filter = Math.min(limit - 1 - discovery, v[3]);
    var payload = Math.min(limit - 1 - discovery - filter, Math.ceil(v[3] / 2), Math.ceil(filter * v[5] / 100));
    var used = 1 + discovery + filter + payload;
    var sizes = [1, discovery, filter, payload, v[2] - used, 64 - v[2]];
    var el = Fig.svg(ctx.stage), cols = el.w < 480 ? 8 : 16, pitch = (el.w - 16) / cols;
    var row = 144 / (64 / cols), slot = 0;
    sizes.forEach(function (n, i) {
      for (var j = 0; j < n; j++, slot++) {
        el("rect", { x: 8 + (slot % cols) * pitch, y: 8 + Math.floor(slot / cols) * row,
          width: pitch - 3, height: row - 3, rx: 2, "class": colors[i] });
      }
      var narrow = el.w < 600;
      el("text", { x: 8 + (i % (narrow ? 3 : 6)) * (el.w - 12) / (narrow ? 3 : 6),
        y: narrow ? 175 + Math.floor(i / 3) * 25 : 186, "class": "ink",
        text: (el.w < 320 && i === 1 ? "Discover" : labels[i]) + " " + n });
    });
    Fig.readout(ctx.readout, [
      { label: "Issued", value: used + " of " + v[2], claim: true },
      { label: "Reserved", value: used + " MiB" }
    ]);
  }
  inputs.forEach(function (e) { e.addEventListener("input", draw); });
  return draw;
});
