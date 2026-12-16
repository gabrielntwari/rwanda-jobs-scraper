import { useEffect, useState } from "react";
type Account = {
  admin?: boolean;
  verified?: boolean;
  signedIn?: boolean;
  prefs?: Record<string, string[]>;
  items?: Record<string, boolean>;
};
export function usePlanner() {
  const [account, setAccount] = useState<Account>({});
  const [items, update] = useState<string[]>([]);
  const [imports, setImports] = useState<string[]>([]);
  const [importing, busy] = useState(false);
  const [ready, finish] = useState(false);
  const [warning, warn] = useState("");
  useEffect(() => {
    let active = true;
    async function load() {
      try {
        const res = await fetch("/api/planner", { cache: "no-store" });
        if (!res.ok) throw Error();
        const data = await res.json();
        if (!active) return;
        setAccount(data);
        if (data.verified) {
          update(Object.keys(data.items || {}));
          try {
            const guest =
              JSON.parse(localStorage.getItem("rw2:planner") || "null") ||
              JSON.parse(localStorage.getItem("rw2:saved") || "[]").map(
                (x: string) => "saved:" + x,
              );
            setImports(
              guest.filter(
                (id: string) => id.startsWith("saved:") && !data.items?.[id],
              ),
            );
          } catch {}
          return;
        }
      } catch {
        if (active)
          warn("Account sync unavailable. Changes will stay on this device.");
      } finally {
        if (active) finish(true);
      }
      try {
        const guest = JSON.parse(localStorage.getItem("rw2:planner") || "null");
        const old = JSON.parse(localStorage.getItem("rw2:saved") || "[]");
        if (active)
          update(
            Array.isArray(guest) ? guest : old.map((s: string) => "saved:" + s),
          );
      } catch {}
    }
    load();
    const restore = (e: PageTransitionEvent) => {
      if (e.persisted) load();
    };
    window.addEventListener("pageshow", restore);
    return () => {
      active = false;
      window.removeEventListener("pageshow", restore);
    };
  }, []);
  async function transfer() {
    busy(true);
    try {
      for (const id of imports) {
        const res = await fetch("/api/planner", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            field: "saved",
            key: id.slice(6),
            state: true,
          }),
        });
        if (!res.ok) throw Error();
        update((old) => Array.from(new Set([...old, id])));
        setImports((old) => old.filter((x) => x !== id));
      }
    } catch {
      warn("Some guest bookmarks could not be copied. Please retry.");
    } finally {
      busy(false);
    }
  }
  function toggle(key: string, field = "saved") {
    const id = field + ":" + key,
      state = !items.includes(id);
    const next = state ? [...items, id] : items.filter((s) => s !== id);
    update(next);
    if (account.verified) {
      fetch("/api/planner", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ key, field, state }),
        keepalive: true,
      })
        .then((r) => {
          if (!r.ok) throw Error();
        })
        .catch(() =>
          warn("Could not sync your change. Sign in again and retry."),
        );
    } else
      try {
        localStorage.setItem("rw2:planner", JSON.stringify(next));
      } catch {
        warn("Saved for this session only.");
      }
  }
  const list = (field: string) =>
    items
      .filter((x) => x.startsWith(field + ":"))
      .map((x) => x.slice(field.length + 1));
  return {
    account,
    transfer,
    importing,
    imports,
    ready,
    warning,
    toggle,
    saved: list("saved"),
    applied: list("applied"),
    searches: list("search"),
  };
}
export const extra = [
  "company",
  "education",
  "experience",
  "addedToday",
  "postedWithin",
  "closing",
  "arrangement",
];
export function matches(
  r: Record<string, string>,
  filters: Record<string, string>,
  now: number,
) {
  return Object.entries(filters).every(([k, v]) => {
    if (!v) return true;
    if (k === "addedToday") return r.added === new Date(now + 7200000).toISOString().slice(0, 10);
    if (k === "postedWithin" || k === "closing") {
      const day = (ms: number) => Math.floor((ms + 7200000) / 86400000);
      const delta =
        k === "closing"
          ? day(Date.parse(r.deadline)) - day(now)
          : day(now) - day(Date.parse(r.posted));
      return delta >= 0 && delta < (v === "Today" ? 1 : parseInt(v));
    }
    if (k === "arrangement")
      return new RegExp("\\b" + v + "\\b", "i").test(r.title || "");
    return r[k] === v;
  });
}
export function recommended(
  r: Record<string, string>,
  prefs?: Record<string, string[]>,
) {
  if (!prefs?.types?.includes(r.category)) return false;
  const has = (k: string, text: string) =>
    !prefs[k]?.length ||
    prefs[k].some((w) => text.toLowerCase().includes(w.toLowerCase()));
  return (
    has("keywords", r.title + " " + r.company) &&
    has("locations", r.district || "Rwanda") &&
    has("sectors", r.industry + " " + r.job_function)
  );
}
