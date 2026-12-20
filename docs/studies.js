// All studies and both directories remain readable without scripting.
(() => {
  const tabs = document.querySelector(".study-tabs");
  if (tabs) {
    function browse() {
      const hash = location.hash.slice(1);
      const legacy = {
        local: "sql", sql: "sql", taxi: "storage", storage: "storage",
        "storage-taxi": "storage", "storage-work": "storage", "primitives-iceberg": "iceberg"
      };
      if (Object.hasOwn(legacy, hash)) {
        location.replace("benchmark-" + legacy[hash] + ".html#" + (hash === "taxi" ? "storage-taxi" : hash));
        return;
      }
      if (/^(scaling|primitives|runtime|storage-|datasets)/.test(hash)) {
        location.replace("benchmark-archive.html#" + hash);
        return;
      }
      const active = hash === "integrations" ? "#integrations" : "#questions";
      for (const link of tabs.querySelectorAll("a")) {
        document.querySelector(link.hash).hidden = link.hash !== active;
        if (link.hash === active) link.setAttribute("aria-current", "page");
        else link.removeAttribute("aria-current");
      }
    }
    tabs.addEventListener("click", event => {
      const link = event.target.closest("a");
      if (!link || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      if (location.hash !== link.hash) history.pushState(null, "", link.hash);
      browse();
    });
    window.addEventListener("hashchange", browse);
    browse();
  }
  function reveal() {
    const target = document.getElementById(location.hash.slice(1));
    if (target?.matches("details")) target.open = true;
  }
  window.addEventListener("hashchange", reveal);
  reveal();
})();
