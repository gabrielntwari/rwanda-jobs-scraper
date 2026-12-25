const range = document.querySelector("#range");
function drawRuns() {
  const today = new Date(Date.now() + 7200000);
  today.setUTCDate(today.getUTCDate() - Number(range.value) + 1);
  const cutoff = today.toISOString().slice(0, 10);
  let completed = 0,
    failed = 0;
  for (const row of document.querySelectorAll(".run-day")) {
    row.hidden = row.dataset.day < cutoff;
    if (row.hidden) continue;
    completed += Number(row.dataset.ok);
    failed += Number(row.dataset.failed);
  }
  document.querySelector("#totals").textContent =
    completed + failed
      ? completed +
        " completed · " +
        failed +
        " failed · " +
        Math.round((completed * 100) / (completed + failed)) +
        "% completed"
      : "No runs recorded in this period.";
}
range.addEventListener("change", drawRuns);
drawRuns();
for (const section of document.querySelectorAll(".ops-table")) {
  const rows = Array.from(section.querySelectorAll(".row"));
  if (!rows.length) continue;
  const tools = document.createElement("div");
  tools.className = "ops-controls";
  const input = document.createElement("input"),
    select = document.createElement("select"),
    count = document.createElement("span");
  input.type = "search";
  input.placeholder =
    section.id === "activity" ? "Search activity" : "Search source or issue";
  input.setAttribute("aria-label", input.placeholder);
  select.setAttribute(
    "aria-label",
    "Sort " + section.querySelector("h2").textContent,
  );
  for (const label of [
    "Newest first",
    "Oldest first",
    section.id ? "Administrator" : "Source",
    section.id ? "Action" : "Reason",
  ])
    select.add(new Option(label));
  count.setAttribute("role", "status");
  tools.append(input, select, count);
  rows[0].before(tools);
  const results = document.createElement("div");
  tools.after(results);
  function update() {
    const index = select.selectedIndex;
    const ordered = rows.slice();
    if (index === 1) ordered.reverse();
    if (index >= 2)
      ordered.sort((a, b) =>
        a.children[index - 2].textContent.localeCompare(
          b.children[index - 2].textContent,
          undefined,
          { numeric: true },
        ),
      );
    const matches = ordered.filter((row) =>
      row.textContent.toLowerCase().includes(input.value.toLowerCase().trim()),
    );
    count.textContent = matches.length + " of " + rows.length;
    results.replaceChildren(...matches);
  }
  input.addEventListener("input", update);
  select.addEventListener("change", update);
  update();
}
