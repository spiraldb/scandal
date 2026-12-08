// Interactive category filters for Chapter 9 capability grids (matrix.html).
// Classic script, zero network, zero colour literals.
(function () {
  "use strict";

  function wireGrid(ctrl) {
    var targetId = ctrl.getAttribute("data-filter-target");
    var tbl = targetId && document.getElementById(targetId);
    if (!tbl) return;
    var buttons = Array.prototype.slice.call(ctrl.querySelectorAll('.seg button[role="radio"]'));
    var countEl = ctrl.querySelector(".grid-count");
    var rows = Array.prototype.slice.call(tbl.querySelectorAll("tbody tr"));

    function apply(cat) {
      var shown = 0;
      var total = 0;
      rows.forEach(function (tr) {
        var isCat = tr.classList.contains("cat-row");
        var rcat = tr.getAttribute("data-cat") || "";
        var match = cat === "all" || rcat === cat;
        tr.classList.toggle("is-hidden", !match);
        if (!isCat) {
          total++;
          if (match) shown++;
        }
      });
      if (countEl) {
        countEl.textContent = cat === "all"
          ? total + " capabilities"
          : shown + " of " + total + " capabilities";
      }
      buttons.forEach(function (b) {
        var active = b.getAttribute("data-value") === cat;
        b.setAttribute("aria-checked", active ? "true" : "false");
        b.tabIndex = active ? 0 : -1;
      });
    }

    buttons.forEach(function (btn, idx) {
      btn.addEventListener("click", function () {
        apply(btn.getAttribute("data-value") || "all");
      });
      btn.addEventListener("keydown", function (ev) {
        var next = null;
        if (ev.key === "ArrowRight" || ev.key === "ArrowDown") next = (idx + 1) % buttons.length;
        else if (ev.key === "ArrowLeft" || ev.key === "ArrowUp") next = (idx - 1 + buttons.length) % buttons.length;
        else if (ev.key === "Home") next = 0;
        else if (ev.key === "End") next = buttons.length - 1;
        if (next !== null) {
          ev.preventDefault();
          buttons[next].focus();
          apply(buttons[next].getAttribute("data-value") || "all");
        }
      });
    });

    apply("all");
  }

  function init() {
    Array.prototype.slice.call(document.querySelectorAll(".grid-controls")).forEach(wireGrid);
  }

  if (typeof document !== "undefined") {
    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init);
    else init();
  }
})();
