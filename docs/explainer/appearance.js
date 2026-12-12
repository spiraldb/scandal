// Runs before the stylesheet so an explicit preference applies on the first paint.
(function () {
  "use strict";
  var key = "scandal.appearance";
  var system = window.matchMedia("(prefers-color-scheme: dark)");
  var root = document.documentElement;

  function apply(choice) {
    if (choice !== "dark" && choice !== "light") choice = "system";
    var theme = choice === "system" ? (system.matches ? "dark" : "light") : choice;
    root.dataset.appearance = choice;
    var radio = document.querySelector('input[name="appearance"][value="' + choice + '"]');
    if (radio) radio.checked = true;
    if (root.dataset.theme !== theme) {
      root.dataset.theme = theme;
      window.dispatchEvent(new Event("sp:appearance"));
    }
  }

  function restore() {
    var choice = root.dataset.appearance;
    try { choice = localStorage.getItem(key); } catch (_) { /* Storage may be disabled. */ }
    apply(choice);
  }
  restore();
  system.addEventListener("change", function () { apply(root.dataset.appearance); });
  window.addEventListener("pageshow", function (event) { if (event.persisted) restore(); });
  window.addEventListener("storage", function (event) {
    if (event.key === key || event.key === null) restore();
  });
  document.addEventListener("change", function (event) {
    if (event.target.name !== "appearance") return;
    apply(event.target.value);
    try { localStorage.setItem(key, root.dataset.appearance); } catch (_) { /* Use this page only. */ }
  });
})();
