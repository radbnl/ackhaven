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

  let selected = columns.findIndex(column => column.hasAttribute("data-active"));
  const steps = chart.querySelector(".chart-steps");
  function show(column) {
    columns[selected].removeAttribute("data-active");
    columns[selected].tabIndex = -1;
    column.setAttribute("data-active", "");
    column.tabIndex = 0;
    selected = columns.indexOf(column);
    reading.textContent = column.getAttribute("aria-label");
    if (steps) {
      steps.firstElementChild.setAttribute("aria-disabled", String(selected === 0));
      steps.lastElementChild.setAttribute("aria-disabled", String(selected === columns.length - 1));
    }
  }
  if (steps) {
    steps.hidden = false;
    show(columns[selected]);
    for (const step of steps.children) {
      step.addEventListener("click", () => {
        const next = columns[selected + Number(step.dataset.chartStep)];
        if (next) show(next);
      });
    }
  }
  for (const [index, column] of columns.entries()) {
    column.addEventListener("pointerenter", () => show(column));
    column.addEventListener("click", () => show(column));
    column.addEventListener("focus", () => show(column));
    column.addEventListener("keydown", (event) => {
      const positions = { ArrowLeft: index - 1, ArrowRight: index + 1, Home: 0, End: columns.length - 1 };
      if (!Object.hasOwn(positions, event.key)) return;
      event.preventDefault();
      columns[Math.max(0, Math.min(columns.length - 1, positions[event.key]))].focus();
    });
  }
}

const live = document.getElementById("queue-live");
if (live) {
  const url = new URL(live.dataset.liveUrl, location.origin);
  if (live.dataset.source) url.searchParams.set("source", live.dataset.source);
  const status = document.getElementById("live-status");
  let request;
  live.closest("label").hidden = false;

  function boxes() {
    return Array.from(document.querySelectorAll('input[form="remove-selected"]'));
  }

  function syncSelection() {
    const all = document.getElementById("select-displayed");
    if (!all) return;
    const items = boxes();
    const count = items.filter(item => item.checked).length;
    all.hidden = false;
    all.checked = count === items.length;
    all.indeterminate = count > 0 && count < items.length;
    const remove = document.getElementById("remove-selection");
    remove.disabled = count === 0;
    remove.textContent = count ? `Remove selected (${count})` : "Remove selected";
  }
  syncSelection();
  document.addEventListener("change", (event) => {
    if (event.target.id === "select-displayed") {
      for (const box of boxes()) box.checked = event.target.checked;
    } else if (event.target.form?.id !== "remove-selected") {
      return;
    }
    syncSelection();
  });

  function updateSections(html) {
    const doc = new DOMParser().parseFromString(html, "text/html");
    const parts = Array.from(document.querySelectorAll("[data-live-part]"));
    if (!parts.every(part => doc.getElementById(part.id)?.hasAttribute("data-live-part"))) {
      throw new Error("Missing queue snapshot");
    }
    const selected = new Set(boxes().filter(item => item.checked).map(item => item.value));
    const focus = document.activeElement;
    for (const part of parts) {
      // Keep the filter usable while its menu is open or a choice is unapplied.
      if (part.id === "queue-toolbar" && (part.contains(focus) ||
          part.querySelector("select").value !== live.dataset.source)) continue;
      const next = doc.getElementById(part.id);
      if (part.isEqualNode(next)) continue;
      const scroll = Array.from(part.querySelectorAll(".scroll"), table => table.scrollLeft);
      part.replaceWith(next);
      next.querySelectorAll(".scroll").forEach((table, i) => { table.scrollLeft = scroll[i] || 0; });
    }
    for (const box of boxes()) box.checked = selected.has(box.value);
    syncSelection();
    if (!focus.isConnected && focus.id) {
      (document.getElementById(focus.id) || document.getElementById("pending-deliveries"))?.focus({preventScroll: true});
    }
  }

  async function refresh() {
    if (!live.checked || document.hidden || request) return;
    request = new AbortController();
    const timeout = setTimeout(() => request?.abort(), 15000);
    try {
      const response = await fetch(url, {cache: "no-store", credentials: "same-origin", signal: request.signal});
      if (response.redirected || response.status === 403) {
        live.checked = false;
        status.textContent = "Live updates stopped. Refresh the page to check your sign-in.";
        return;
      }
      if (!response.ok) throw new Error("Queue unavailable");
      const html = await response.text();
      if (live.checked && !document.hidden && !request.signal.aborted) {
        updateSections(html);
        status.textContent = "";
      }
    } catch {
      if (live.checked && !document.hidden) status.textContent = "Update failed. Retrying…";
    } finally {
      clearTimeout(timeout);
      request = null;
    }
  }

  live.addEventListener("change", () => {
    if (live.checked) refresh();
    else {
      request?.abort();
      status.textContent = "Live updates paused.";
    }
  });
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) request?.abort();
    else refresh();
  });
  setInterval(refresh, 5000);
}
