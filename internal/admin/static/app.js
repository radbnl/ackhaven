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
