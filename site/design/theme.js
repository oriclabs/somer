/**
 * Light and dark mode, the same on every BioLang site.
 *
 * The reader's own choice wins and is remembered; without one, the system
 * setting decides and is followed live. Load this in <head>, before the
 * stylesheet paints, so a page never flashes the wrong mode:
 *
 *   <script src="/design/theme.js"></script>
 *
 * It sets data-theme on <html>, and the "dark" class beside it for pages
 * styled with Tailwind's class strategy. Controls call BioLangTheme.toggle()
 * or BioLangTheme.set("light" | "dark" | "system").
 */
(function () {
  var KEY = "theme";
  var root = document.documentElement;
  var system = window.matchMedia ? window.matchMedia("(prefers-color-scheme: dark)") : null;

  function stored() {
    try {
      var value = localStorage.getItem(KEY);
      return value === "light" || value === "dark" ? value : null;
    } catch (error) {
      return null;
    }
  }
  function resolved() {
    return stored() || (system && system.matches ? "dark" : "light");
  }
  function apply() {
    var mode = resolved();
    root.setAttribute("data-theme", mode);
    root.classList.toggle("dark", mode === "dark");
    root.classList.toggle("light", mode === "light");
    try {
      document.dispatchEvent(new CustomEvent("biolang:theme", { detail: { mode: mode, chosen: stored() !== null } }));
    } catch (error) {}
    return mode;
  }
  function set(mode) {
    try {
      if (mode === "light" || mode === "dark") localStorage.setItem(KEY, mode);
      else localStorage.removeItem(KEY);
    } catch (error) {}
    return apply();
  }

  window.BioLangTheme = {
    get: resolved,
    choice: function () { return stored() || "system"; },
    set: set,
    toggle: function () { return set(resolved() === "dark" ? "light" : "dark"); },
  };

  apply();
  if (system) {
    var follow = function () { if (!stored()) apply(); };
    if (system.addEventListener) system.addEventListener("change", follow);
    else if (system.addListener) system.addListener(follow);
  }
  // Another tab changed the choice.
  window.addEventListener("storage", function (event) { if (event.key === KEY) apply(); });
})();
