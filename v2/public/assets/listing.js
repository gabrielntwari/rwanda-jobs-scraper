(async () => {
  const root = document.querySelector("[data-job]");
  try {
    if (localStorage.getItem("rj-theme") === "dark")
      document.documentElement.classList.add("night");
    const back = document.querySelector("#return");
    if (
      document.referrer &&
      new URL(document.referrer).origin === location.origin &&
      new URL(document.referrer).pathname === "/"
    ) {
      back.onclick = (e) => {
        if (history.length > 1) {
          e.preventDefault();
          history.back();
        }
      };
      const last = sessionStorage.getItem("rj:return");
      if (last?.startsWith("/?")) back.href = last;
    }
    if (!root) return;
    const recent = JSON.parse(localStorage.getItem("rj:recent") || "[]");
    localStorage.setItem(
      "rj:recent",
      JSON.stringify(
        [
          location.pathname,
          ...recent.filter((p) => p !== location.pathname),
        ].slice(0, 40),
      ),
    );
  } catch {}
  if (!root) return;
  const key = root.dataset.job;
  const note = document.querySelector("#planner-status");
  try {
    const res = await fetch("/api/planner", { cache: "no-store" });
    if (!res.ok) throw Error();
    const user = await res.json();
    const guest = () =>
      JSON.parse(localStorage.getItem("rw2:planner") || "null") ||
      JSON.parse(localStorage.getItem("rw2:saved") || "[]").map(
        (k) => "saved:" + k,
      );
    for (const button of root.querySelectorAll("[data-field]")) {
      const field = button.dataset.field,
        id = field + ":" + key;
      let selected = user.verified ? !!user.items[id] : guest().includes(id);
      function paint() {
        button.setAttribute("aria-pressed", String(selected));
        button.textContent =
          field === "saved"
            ? selected
              ? "Saved"
              : "Save"
            : selected
              ? "Applied ✓"
              : "Mark applied";
        button.disabled = false;
      }
      paint();
      button.onclick = async () => {
        button.disabled = true;
        try {
          if (user.verified) {
            const result = await fetch("/api/planner", {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ field, key, state: !selected }),
            });
            if (!result.ok) throw Error();
          } else {
            const current = new Set(guest());
            selected ? current.delete(id) : current.add(id);
            localStorage.setItem("rw2:planner", JSON.stringify([...current]));
          }
          selected = !selected;
          note.textContent =
            (field === "applied"
              ? "Tracker updated. No application was sent. "
              : "") +
            (user.verified ? "Account updated." : "Updated on this device.");
        } catch {
          note.textContent = "Update failed. Please retry.";
        }
        paint();
      };
    }
  } catch {
    note.textContent =
      "Tracking unavailable. You can still apply using the original listing.";
  }
})();
