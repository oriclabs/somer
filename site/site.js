// The light and dark switch in the header. design/theme.js does the work.
(function () {
  var button = document.getElementById("mode");
  if (!button || !window.BioLangTheme) return;
  function label() {
    button.textContent = window.BioLangTheme.get() === "dark" ? "Light mode" : "Dark mode";
  }
  label();
  button.addEventListener("click", function () {
    window.BioLangTheme.toggle();
  });
  document.addEventListener("biolang:theme", label);
})();
