(function() {
  const root = document.documentElement;
  const relRoot = document.body.getAttribute("data-root") || "";

  // Theme toggle
  const themeBtn = document.getElementById("theme-toggle");
  function setTheme(t) {
    root.setAttribute("data-theme", t);
    try { localStorage.setItem("clusterio-docs-theme", t); } catch (_) {}
    if (themeBtn) themeBtn.textContent = t === "dark" ? "☀" : "☾";
  }
  const saved = (() => { try { return localStorage.getItem("clusterio-docs-theme"); } catch (_) { return null; } })();
  const initial = saved || (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  setTheme(initial);
  if (themeBtn) {
    themeBtn.addEventListener("click", () => setTheme(root.getAttribute("data-theme") === "dark" ? "light" : "dark"));
  }

  // Mobile sidebar
  const menuBtn = document.getElementById("menu-toggle");
  const sidebar = document.getElementById("sidebar");
  const sbBack = document.getElementById("sidebar-backdrop");
  function toggleSidebar(open) {
    sidebar.classList.toggle("open", open);
    sbBack.classList.toggle("open", open);
  }
  if (menuBtn) menuBtn.addEventListener("click", () => toggleSidebar(!sidebar.classList.contains("open")));
  if (sbBack) sbBack.addEventListener("click", () => toggleSidebar(false));

  // Copy code buttons
  document.querySelectorAll(".code-copy").forEach((btn) => {
    btn.addEventListener("click", () => {
      const code = btn.closest(".code-wrap").querySelector("pre code").textContent;
      if (navigator.clipboard) {
        navigator.clipboard.writeText(code).then(() => {
          btn.textContent = "Copied!";
          setTimeout(() => { btn.textContent = "Copy"; }, 1200);
        });
      }
    });
  });

  // Scroll-spy for right-hand TOC
  const tocLinks = [...document.querySelectorAll(".toc-list a")];
  if (tocLinks.length && "IntersectionObserver" in window) {
    const map = new Map();
    tocLinks.forEach((a) => {
      const id = a.getAttribute("href").slice(1);
      const el = document.getElementById(id);
      if (el) map.set(el, a);
    });
    const obs = new IntersectionObserver((entries) => {
      for (const e of entries) {
        if (e.isIntersecting) {
          tocLinks.forEach((a) => a.classList.remove("active"));
          const link = map.get(e.target);
          if (link) link.classList.add("active");
        }
      }
    }, { rootMargin: "-72px 0px -72% 0px", threshold: 0 });
    map.forEach((_, el) => obs.observe(el));
  }

  // Search Modal (Cmd+K / Ctrl+K / '/')
  const backdrop = document.getElementById("search-backdrop");
  const input = document.getElementById("search-input");
  const resultsEl = document.getElementById("search-results");
  const trigger = document.getElementById("search-trigger");
  let indexData = null;
  let selIdx = 0;

  async function ensureIndex() {
    if (indexData) return indexData;
    try {
      const r = await fetch(relRoot + "assets/search-index.json");
      indexData = await r.json();
    } catch (_) {
      indexData = [];
    }
    return indexData;
  }

  function esc(s) { return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;"); }

  function renderResults(q) {
    const query = q.trim().toLowerCase();
    const items = (indexData || []).filter((it) => {
      if (!query) return it.kind === "page";
      return (it.title + " " + it.section + " " + it.text).toLowerCase().includes(query);
    }).slice(0, 14);
    selIdx = 0;
    if (!items.length) {
      resultsEl.innerHTML = '<div class="search-empty">No matching documentation found.</div>';
      return;
    }
    resultsEl.innerHTML = items.map((it, i) =>
      '<a class="search-item' + (i === 0 ? " selected" : "") + '" href="' + relRoot + it.url + '">' +
      '<div class="search-item-title">' + esc(it.title) + '</div>' +
      '<div class="search-item-meta">' + esc(it.section) + (it.desc ? " · " + esc(it.desc) : "") + '</div></a>'
    ).join("");
  }

  async function openSearch() {
    backdrop.classList.add("open");
    await ensureIndex();
    input.value = "";
    renderResults("");
    input.focus();
  }
  function closeSearch() { backdrop.classList.remove("open"); }

  if (trigger) trigger.addEventListener("click", openSearch);
  backdrop.addEventListener("click", (e) => { if (e.target === backdrop) closeSearch(); });
  input.addEventListener("input", () => renderResults(input.value));
  input.addEventListener("keydown", (e) => {
    const items = [...resultsEl.querySelectorAll(".search-item")];
    if (e.key === "Escape") { closeSearch(); return; }
    if (!items.length) return;
    if (e.key === "ArrowDown") { e.preventDefault(); selIdx = (selIdx + 1) % items.length; }
    else if (e.key === "ArrowUp") { e.preventDefault(); selIdx = (selIdx - 1 + items.length) % items.length; }
    else if (e.key === "Enter") { e.preventDefault(); items[selIdx].click(); return; }
    items.forEach((el, i) => el.classList.toggle("selected", i === selIdx));
  });

  document.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
      e.preventDefault();
      backdrop.classList.contains("open") ? closeSearch() : openSearch();
    } else if (e.key === "/" && !backdrop.classList.contains("open") && document.activeElement.tagName !== "INPUT" && document.activeElement.tagName !== "TEXTAREA") {
      e.preventDefault();
      openSearch();
    } else if (e.key === "Escape" && backdrop.classList.contains("open")) {
      closeSearch();
    }
  });
})();
