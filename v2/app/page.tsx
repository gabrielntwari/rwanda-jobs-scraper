"use client";
import { useEffect, useState } from "react";
import dynamic from "next/dynamic";
const Chart = dynamic(() => import("./chart"), { ssr: false });
const origin = "https://rwanda-jobs-scraper.onrender.com";
const pages = {
  jobs: "Find jobs",
  insights: "Market insights",
  sources: "Sources",
};
type Page = keyof typeof pages;
type Row = Record<string, string>;
type Feed = { rows: Row[]; updated: number; boards: string[] };
function tally(rows: Row[], field: string) {
  const counts = new Map<string, number>();
  for (const r of rows)
    if (r[field]) counts.set(r[field], (counts.get(r[field]) || 0) + 1);
  return [...counts].sort((a, b) => b[1] - a[1]);
}
const criteria = {
  category: "All types",
  district: "All locations",
  sector: "All sectors",
  source: "All sources",
};
const fmt = new Intl.DateTimeFormat("en-GB", {
  day: "numeric",
  month: "short",
  year: "numeric",
  timeZone: "Africa/Kigali",
});
export default function Home() {
  const [page, setPage] = useState<Page>("jobs"),
    [feed, setFeed] = useState<Feed>(),
    [status, setStatus] = useState(""),
    [q, search] = useState(""),
    [filters, set] = useState<Row>({}),
    [limit, show] = useState(24),
    [refresh, retry] = useState(0),
    [sort, order] = useState("Newest first");
  function reset() {
    search("");
    set({});
    show(24);
    order("Newest first");
  }
  useEffect(() => {
    if ("serviceWorker" in navigator)
      navigator.serviceWorker.register("./sw.js").catch(() => {});
  }, []);
  useEffect(() => {
    const ctrl = new AbortController(),
      key = "rw2:" + page;
    setStatus("Loading…");
    try {
      const old = localStorage.getItem(key);
      if (old) {
        setFeed(JSON.parse(old));
        setStatus("Refreshing…");
      }
    } catch {}
    fetch("./api/" + page, { signal: ctrl.signal })
      .then((r) => {
        if (!r.ok) throw Error();
        return r.json();
      })
      .then((data) => {
        if (ctrl.signal.aborted) return;
        setFeed(data);
        setStatus("");
        try {
          localStorage.setItem(key, JSON.stringify(data));
        } catch {}
      })
      .catch(() => {
        if (!ctrl.signal.aborted) setStatus("Update unavailable");
      });
    const timer = setInterval(() => retry((v) => v + 1), 300000);
    return () => {
      ctrl.abort();
      clearInterval(timer);
    };
  }, [page, refresh]);
  const jobs = page === "jobs",
    sources = page === "sources";
  const rows = (feed?.rows || []).filter(
    (r) => !jobs || !r.deadline || Date.parse(r.deadline) > Date.now(),
  );
  const results = rows.filter(
    (r) =>
      Object.entries(filters).every(([k, v]) => !v || r[k] === v) &&
      [r.title, r.company, r.Source]
        .join(" ")
        .toLowerCase()
        .includes(q.trim().toLowerCase()),
  );
  if (jobs && sort === "Closing soon")
    results.sort((a, b) =>
      (a.deadline || "z").localeCompare(b.deadline || "z"),
    );
  const fields = sources
    ? { Channel: "All channels", "Latest record": "All statuses" }
    : criteria;
  return (
    <>
      <header>
        <div className="wrap">
          <strong>
            Rwanda<span>Jobs</span> <small>V2</small>
          </strong>
          <nav>
            {(Object.keys(pages) as Page[]).map((p) => (
              <button
                key={p}
                aria-pressed={page === p}
                onClick={() => {
                  if (p !== page) {
                    setFeed(undefined);
                    reset();
                    setPage(p);
                  }
                }}
              >
                {pages[p]}
              </button>
            ))}
          </nav>
          <a href={origin + "/alerts"}>My alerts ↗</a>
          <a href={origin + "/"}>V1</a>
        </div>
      </header>
      <main className="wrap">
        <section>
          <div>
            <h1>{jobs ? "Find your next opportunity" : pages[page]}</h1>
            {feed && (
              <div>
                {rows.length.toLocaleString()}{" "}
                {jobs
                  ? "open listings"
                  : sources
                    ? "tracked sources"
                    : "historical listings including closed opportunities"}
              </div>
            )}
          </div>
          <input
            type="search"
            aria-label="Search"
            placeholder={
              sources
                ? "Search sources…"
                : jobs
                  ? "Search job titles or employers…"
                  : "Search employers…"
            }
            value={q}
            onChange={(e) => {
              search(e.target.value);
              show(24);
            }}
          />
        </section>
        <div className="filters">
          {Object.entries(fields).map(([k, label]) => {
            const counts = new Map(tally(rows, k));
            return (
              <select
                key={k}
                aria-label={label}
                value={filters[k] || ""}
                onChange={(e) => {
                  set({ ...filters, [k]: e.target.value });
                  show(24);
                }}
              >
                <option value="">{label}</option>
                {Array.from(
                  new Set([
                    ...counts.keys(),
                    ...(k === "source" ? feed?.boards || [] : []),
                  ]),
                )
                  .sort()
                  .map((v) => (
                    <option key={v} value={v}>
                      {v} ({counts.get(v) || 0})
                    </option>
                  ))}
              </select>
            );
          })}
          {jobs && (
            <select
              aria-label="Sort"
              value={sort}
              onChange={(e) => order(e.target.value)}
            >
              <option>Newest first</option>
              <option>Closing soon</option>
            </select>
          )}
          <button onClick={reset}>Reset</button>
        </div>
        <div className="line" role="status">
          <b>{feed && results.length.toLocaleString() + " results"}</b>
          <span>
            {feed &&
              "Snapshot " +
                new Date(feed.updated * 1000).toLocaleString() +
                " · "}
            {status} <button onClick={() => retry(refresh + 1)}>Refresh</button>
          </span>
        </div>
        {feed && !results.length && (
          <article>
            No matches. Try clearing a filter or changing your search.
          </article>
        )}
        {page === "insights" && results.length > 0 ? (
          <>
            <div className="stats">
              {["company", "district", "sector", "source"].map((k, i) => (
                <article key={k}>
                  <strong>{tally(results, k).length}</strong>
                  {["Employers", "Locations", "Sectors", "Sources"][i]}
                </article>
              ))}
            </div>
            <div className="charts">
              {Object.entries({ ...criteria, company: "", added: "" }).map(
                ([k], i) => (
                  <Chart
                    key={k}
                    title={
                      [
                        "Listing types",
                        "Top locations",
                        "Top sectors",
                        "Top sources",
                        "Top employers",
                        "Latest collection dates",
                      ][i]
                    }
                    data={
                      k === "added"
                        ? tally(results, k)
                            .sort((a, b) => b[0].localeCompare(a[0]))
                            .slice(0, 7)
                        : tally(results, k).slice(0, 7)
                    }
                  />
                ),
              )}
            </div>
          </>
        ) : (
          <>
            <div className="grid">
              {results.slice(0, limit).map((r, i) =>
                sources ? (
                  <article key={i}>
                    <span>
                      {r.Channel} · {r.Visible} open
                    </span>
                    <h3>{r.Source}</h3>
                    {r["Latest record"]} · {r["Run (Kigali)"]}
                  </article>
                ) : (
                  <article key={i}>
                    <div className="line">
                      <small>{r.category}</small>
                      {r.source}
                    </div>
                    <h3>{r.title}</h3>
                    <b>{r.company}</b>
                    <p>{[r.district, r.sector].filter(Boolean).join(" · ")}</p>
                    <footer>
                      {r.deadline
                        ? "Closes " + fmt.format(new Date(r.deadline))
                        : "Check deadline at source"}
                      {/^https?:\/\//i.test(r.source_url) && (
                        <a
                          target="_blank"
                          rel="noopener noreferrer"
                          href={r.source_url}
                        >
                          View listing ↗
                        </a>
                      )}
                    </footer>
                  </article>
                ),
              )}
            </div>
            {limit < results.length && (
              <button className="more" onClick={() => show(limit + 24)}>
                Show more
              </button>
            )}
          </>
        )}
      </main>
    </>
  );
}
