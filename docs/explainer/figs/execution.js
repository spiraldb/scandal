// Compare the expected time still exposed once a data slot opens.
// The probe can use spare capacity and starts now. The data read waits
// for both the slot and (if probing) a possible hit.
Fig.mount("fig-probe-cost", function (ctx) {
  var inputs = ctx.controls.querySelectorAll("input");
  Fig.legend(ctx.root, [
    { label: "expected data time", cls: "is-claim" },
    { label: "uncovered probe wait", cls: "is-keep" }
  ]);
  function draw() {
    var cover = Number(inputs[0].value), miss = Number(inputs[1].value);
    var wait = Math.max(0, 12 - cover), data = 15 * (1 - miss / 100);
    ctx.controls.querySelector("[data-cover]").textContent = cover + " ms";
    ctx.controls.querySelector("[data-miss]").textContent = miss + "%";
    var el = Fig.svg(ctx.stage), x = Fig.scale.linear([0, 27], [6, el.w - 6]);
    function bar(y, name, delay, read) {
      el("text", { x: 6, y: y, text: name, "class": "strong" });
      el("text", { x: el.w - 6, y: y, text: Fig.fmt.num(delay + read, 2) + " ms", "text-anchor": "end" });
      el("rect", { x: x(0), y: y + 10, width: x(delay) - x(0), height: 19, "class": "is-keep" });
      el("rect", { x: x(delay), y: y + 10, width: x(delay + read) - x(delay), height: 19, "class": "is-claim" });
    }
    bar(20, "Direct read", 0, 15);
    bar(83, "Probe first", wait, data);
    el("line", { x1: x(15), x2: x(15), y1: 30, y2: 131, "class": "rule dashed" });
    el("text", { x: 6, y: 155, text: "0 ms" });
    el("text", { x: x(15), y: 155, text: "15 ms", "text-anchor": "middle" });
    el("text", { x: el.w - 6, y: 155, text: "27 ms", "text-anchor": "end" });
    var diff = 15 - wait - data;
    Fig.readout(ctx.readout, [
      { label: "Faster", value: diff === 0 ? "Tie" : diff > 0 ? "Probe" : "Direct", claim: true },
      { label: "By", value: Fig.fmt.num(Math.abs(diff), 2) + " ms" }
    ]);
  }
  inputs.forEach(function (input) { input.addEventListener("input", draw); });
  return draw;
});
