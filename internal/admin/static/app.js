document.addEventListener("click", async function (event) {
  const button = event.target.closest("[data-copy]");
  if (!button) return;
  const field = document.getElementById(button.dataset.copy);
  if (!field) return;
  let copied = false;
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(field.value);
      copied = true;
    } else {
      field.select();
      copied = document.execCommand("copy");
    }
  } catch { /* Manual copying remains available. */ }
  let feedback = button.parentNode.querySelector(".copy-feedback");
  if (!feedback) {
    feedback = document.createElement("span");
    feedback.className = "copy-feedback";
    feedback.setAttribute("role", "status");
    button.after(feedback);
  }
  feedback.textContent = copied ? "Copied" : "Text selected. Copy it manually.";
  if (!copied) { field.focus(); field.select(); }
});
document.addEventListener("submit", function (e) {
  var question = e.target.getAttribute("data-confirm");
  if (!question) return;
  if (!window.confirm(question)) {
    e.preventDefault();
    return;
  }
  var ok = document.createElement("input");
  ok.type = "hidden";
  ok.name = "confirm";
  ok.value = "1";
  e.target.appendChild(ok);
});

for (const chart of document.querySelectorAll(".activity-chart")) {
  const columns = Array.from(chart.querySelectorAll(".chart-column"));
  const reading = chart.querySelector(".chart-reading");
  if (!columns.length) continue;

  function show(column) {
    chart.querySelector("[data-active]")?.removeAttribute("data-active");
    column.setAttribute("data-active", "");
    reading.textContent = column.getAttribute("aria-label");
  }
  for (const [index, column] of columns.entries()) {
    column.addEventListener("pointerenter", () => show(column));
    column.addEventListener("click", () => show(column));
    column.addEventListener("focus", () => {
      for (const item of columns) item.tabIndex = item === column ? 0 : -1;
      show(column);
    });
    column.addEventListener("keydown", (event) => {
      const positions = { ArrowLeft: index - 1, ArrowRight: index + 1, Home: 0, End: columns.length - 1 };
      if (!Object.hasOwn(positions, event.key)) return;
      event.preventDefault();
      columns[Math.max(0, Math.min(columns.length - 1, positions[event.key]))].focus();
    });
  }
}
