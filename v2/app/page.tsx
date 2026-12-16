"use client";
import ShareListing from "./ShareListing";
import Install from "./Install";
import { useEffect, useState } from "react";
import {
  BriefcaseBusiness,
  ChartNoAxesCombined,
  Layers,
  Bookmark,
  Share2,
  Moon,
  Sun,
  Bell,
  Search,
  RotateCcw,
  RefreshCw,
  ArrowUpRight,
  MapPin,
  Building2,
  Clock,
  Archive,
  ChevronDown,
  Tags,
  Globe2,
  SlidersHorizontal,
  Mail,
  MessageCircle,
  ArrowUp,
  ArrowDownWideNarrow,
  GraduationCap,
  FileText,
} from "lucide-react";
import Rating from "./Rating";
import Filter from "./Filter";
import dynamic from "next/dynamic";
const Insights = dynamic(() => import("./chart"), { ssr: false });
const origin = "";
const pages = {
  jobs: "Find jobs",
  insights: "Market insights",
  sources: "Sources",
  archive: "Archive",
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
  industry: "All industries",
  job_function: "All job functions",
  source: "All sources",
};
const fmt = new Intl.DateTimeFormat("en-GB", {
  day: "numeric",
  month: "short",
  year: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  timeZone: "Africa/Kigali",
});
function savedKey(r: Row) {
  return JSON.stringify([r.source_url, r.title, r.company]);
}
function cardValue(value?: string) {
  const text = value?.trim();
  return !text || /^(unclassified|not specified|unknown|n\/a)$/i.test(text)
    ? "-"
    : text;
}
function Deadline({ value, now }: { value: string; now: number }) {
  const remaining = Date.parse(value) - now;
  if (!Number.isFinite(remaining)) return <span>Deadline not listed</span>;
  const minutes = Math.floor(remaining / 60000);
  const hours = Math.floor(minutes / 60);
  const text =
    hours >= 48
      ? Math.floor(hours / 24) + "d " + (hours % 24) + "h"
      : minutes < 1
        ? "under 1m"
        : hours + "h " + (minutes % 60) + "m";
  return (
    <>
      <time
        className={hours < 24 ? "urgent" : hours < 72 ? "soon" : ""}
        dateTime={value}
      >
        <Clock />
        Closes in {text}
      </time>
      <span>{fmt.format(new Date(value))} CAT</span>
    </>
  );
}
export default function Home() {
  const [dark, setDark] = useState(false);
  useEffect(() => {
    try {
      setDark(localStorage.getItem("rj-theme") === "dark");
    } catch {}
  }, []);
  useEffect(() => {
    document.documentElement.classList.toggle("night", dark);
  }, [dark]);
  const listingUrl = (r: Row) =>
    archive ? r.source_url : new URL(jobPath(r), window.location.origin).href;
  const [sharing, share] = useState<Row>();
  const [now, tick] = useState(Date.now);
  useEffect(() => {
    const update = () => tick(Date.now());
    const timer = setInterval(update, 15000);
    document.addEventListener("visibilitychange", update);
    return () => {
      clearInterval(timer);
      document.removeEventListener("visibilitychange", update);
    };
  }, []);
  const [page, setPage] = useState<Page>("jobs"),
    [feed, setFeed] = useState<Feed>(),
    [status, setStatus] = useState(""),
    [q, search] = useState(""),
    [filters, set] = useState<Row>({}),
    [limit, show] = useState(24),
    [refresh, retry] = useState(0),
    [sort, order] = useState("Closing soon");
  const [expanded, expand] = useState(false);
  const [saved, save] = useState<string[]>([]);
  const [onlySaved, only] = useState(false);
  const [warning, warn] = useState("");
  useEffect(() => {
    try {
      const a = JSON.parse(localStorage.getItem("rw2:saved") || "[]");
      if (Array.isArray(a)) save(a);
    } catch {}
  }, []);
  function toggle(url: string) {
    const next = saved.includes(url)
      ? saved.filter((x) => x !== url)
      : [...saved, url];
    save(next);
    try {
      localStorage.setItem("rw2:saved", JSON.stringify(next));
    } catch {
      warn("Saved for this session only.");
    }
  }
  function reset() {
    only(false);
    search("");
    set({});
    show(24);
    order("Closing soon");
  }
  useEffect(() => {
    if ("serviceWorker" in navigator)
      navigator.serviceWorker.register("./sw.js").catch(() => {});
  }, []);
  useEffect(() => {
    const ctrl = new AbortController(),
      key = "rw2:feed4:" + page;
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
  const archive = page === "archive";
  const jobs = page === "jobs",
    sources = page === "sources";
  const rows = (feed?.rows || []).filter(
    (r) => !jobs || Date.parse(r.deadline || r.archive_at) > now,
  );
  const results = rows.filter(
    (r) =>
      (!onlySaved || saved.includes(savedKey(r))) &&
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
            <i>
              <BriefcaseBusiness size={22} />
            </i>
            Rwanda<span>Jobs</span>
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
                {p === "jobs" ? (
                  <BriefcaseBusiness />
                ) : p === "archive" ? (
                  <Archive />
                ) : p === "sources" ? (
                  <Layers />
                ) : (
                  <ChartNoAxesCombined />
                )}
                {pages[p]}
              </button>
            ))}
          </nav>
          <button
            className="saved"
            title="Saved on this device"
            aria-pressed={onlySaved}
            onClick={() => {
              if (!jobs) {
                setFeed(undefined);
                setPage("jobs");
              }
              reset();
              only(!onlySaved);
            }}
          >
            <Bookmark /> Saved {saved.length || ""}
          </button>
          <button
            className="theme-switch"
            title={dark ? "Light mode" : "Dark mode"}
            aria-label={dark ? "Light mode" : "Dark mode"}
            onClick={() => {
              setDark(!dark);
              try {
                localStorage.setItem("rj-theme", dark ? "light" : "dark");
              } catch {}
            }}
          >
            {dark ? <Sun /> : <Moon />}
          </button>
          <a className="alerts" href={origin + "/alerts"}>
            <Bell /> My alerts
          </a>
        </div>
      </header>
      <main className="wrap">
        <section>
          <div>
            <h1>
              {jobs ? (
                <>
                  Find your next <em>opportunity</em>
                </>
              ) : (
                pages[page]
              )}
            </h1>
            {!jobs && (
              <p>
                {archive
                  ? "Closed and inactive listings. Listings without deadlines move here after one month."
                  : sources
                    ? "Collection status across job boards and employers"
                    : "Distinct listings, including closed opportunities. Industry describes the employer. Job function describes the work."}
              </p>
            )}
          </div>
          <label className="search">
            <Search />{" "}
            <input
              type="search"
              aria-label="Search"
              placeholder={
                sources
                  ? "Search sources…"
                  : jobs || archive
                    ? "Search job titles or employers…"
                    : "Search employers…"
              }
              value={q}
              onChange={(e) => {
                search(e.target.value);
                show(24);
              }}
            />
          </label>
        </section>
        <div className="filters" data-expanded={expanded}>
          <button
            className="showfilters"
            aria-expanded={expanded}
            onClick={() => expand(!expanded)}
          >
            <SlidersHorizontal /> Filters{" "}
            {Object.values(filters).filter(Boolean).length || ""}
            <ChevronDown />
          </button>
          {Object.entries(fields).map(([k, label]) => {
            const counts = new Map(tally(rows, k));
            return (
              <label key={k}>
                {k === "district" ? (
                  <MapPin />
                ) : k === "industry" ? (
                  <Tags />
                ) : k === "source" ? (
                  <Globe2 />
                ) : (
                  <BriefcaseBusiness />
                )}
                <Filter
                  label={label}
                  value={filters[k] || ""}
                  counts={counts}
                  choices={Array.from(
                    new Set([
                      ...counts.keys(),
                      ...(k === "source" ? feed?.boards || [] : []),
                    ]),
                  ).sort()}
                  choose={(value) => {
                    set({ ...filters, [k]: value });
                    show(24);
                  }}
                />
                <ChevronDown />
              </label>
            );
          })}
          <button onClick={reset}>
            <RotateCcw />
            Reset
          </button>
        </div>
        <div className="bar" role="status">
          <h2>
            {onlySaved
              ? "Saved listings"
              : jobs
                ? "Open positions"
                : sources
                  ? "Source directory"
                  : archive
                    ? "Archived listings"
                    : "Market overview"}{" "}
            {feed && <small>{results.length.toLocaleString()}</small>}
          </h2>
          {status}
          {jobs && (
            <label>
              <ArrowDownWideNarrow />
              <Filter
                label="Sort"
                value={sort}
                choices={["Closing soon", "Newest first"]}
                choose={order}
              />
              <ChevronDown />
            </label>
          )}
          <button
            className="refresh"
            aria-label="Refresh"
            title={
              feed
                ? "Refresh · Updated " +
                  new Date(feed.updated * 1000).toLocaleString()
                : "Refresh"
            }
            onClick={() => retry(refresh + 1)}
          >
            <RefreshCw />
          </button>
        </div>
        {warning}
        {onlySaved && (
          <p>
            Open listings saved on this device. Select the bookmark on any
            listing to add or remove it.
          </p>
        )}
        {feed && !results.length && (
          <article>
            No matches. Try clearing a filter or changing your search.
          </article>
        )}
        {page === "insights" && results.length > 0 ? (
          <>
            <div className="stats">
              {["company", "district", "industry", "job_function"].map(
                (k, i) => (
                  <article key={k}>
                    <i>
                      {
                        [
                          <Building2 key="b" />,
                          <MapPin key="m" />,
                          <Tags key="t" />,
                          <BriefcaseBusiness key="g" />,
                        ][i]
                      }
                    </i>
                    <strong>{tally(results, k).length}</strong>
                    {
                      ["Employers", "Locations", "Industries", "Job functions"][
                        i
                      ]
                    }
                  </article>
                ),
              )}
            </div>
            <Insights rows={results} updated={feed!.updated} tally={tally} />
          </>
        ) : (
          <>
            <div className="grid">
              {results.slice(0, limit).map((r, i) =>
                sources ? (
                  <article key={i} className="board">
                    <div className="line">
                      <small>
                        <Globe2 />
                        {r.Channel}
                      </small>
                      <b>{r.Visible} open</b>
                    </div>
                    <h3>{r.Source}</h3>
                    <footer>
                      {r["Latest record"]}
                      <span>{r["Run (Kigali)"]} CAT</span>
                    </footer>
                  </article>
                ) : (
                  <article key={i} className="job">
                    <div className="line">
                      <h3>
                        {jobs && /^https?:\/\//i.test(r.source_url) ? (
                          <a style={{ color: "inherit" }} href={jobPath(r)}>
                            {r.title}
                          </a>
                        ) : (
                          r.title
                        )}
                      </h3>
                    </div>
                    <div className="meta">
                      {r.company && (
                        <b>
                          <Building2 />
                          {r.company}
                        </b>
                      )}
                      <small data-type={r.category}>
                        {r.category === "Tender" ? (
                          <FileText />
                        ) : r.category === "Internship" ? (
                          <GraduationCap />
                        ) : (
                          <BriefcaseBusiness />
                        )}
                        {r.category}
                      </small>
                      {r.district && (
                        <span>
                          <MapPin />
                          {r.district}
                        </span>
                      )}
                      <span>
                        <Building2 />
                        Industry <em>{cardValue(r.industry)}</em>
                      </span>
                      {r.category !== "Tender" && (
                        <span>
                          <Tags />
                          Job function <em>{cardValue(r.job_function)}</em>
                        </span>
                      )}
                      {r.category !== "Tender" && (
                        <span>
                          <Clock />
                          Experience{" "}
                          <em>
                            {r.experience
                              ? /^[0-9+–. -]+$/.test(r.experience)
                                ? r.experience +
                                  (r.experience === "1" ? " year" : " years")
                                : cardValue(r.experience)
                              : "-"}
                          </em>
                        </span>
                      )}
                    </div>
                    <footer>
                      <div className="detail">
                        {archive ? (
                          <span>
                            {r.deadline
                              ? "Archived · Deadline " + r.deadline.slice(0, 10)
                              : "Archived · Listed " + (r.listed || r.added)}
                          </span>
                        ) : (
                          <Deadline value={r.deadline} now={now} />
                        )}
                        {r.deadline_conflict && (
                          <span className="urgent">
                            Dates differ · verify at source
                          </span>
                        )}
                        <span>
                          {r.source === r.company
                            ? "Employer website"
                            : r.source}
                        </span>
                      </div>
                      {/^https?:\/\//i.test(r.source_url) && (
                        <a
                          target="_blank"
                          rel="noopener noreferrer"
                          href={r.source_url}
                        >
                          {archive ? "Original source" : "View & apply"}{" "}
                          <ArrowUpRight />
                        </a>
                      )}
                    </footer>
                    {/^https?:\/\//i.test(r.source_url) && (
                      <div className="listing-actions">
                        {jobs && r.source_url && (
                          <button
                            aria-label={
                              saved.includes(savedKey(r))
                                ? "Remove bookmark"
                                : "Save listing"
                            }
                            aria-pressed={saved.includes(savedKey(r))}
                            onClick={() => toggle(savedKey(r))}
                          >
                            <Bookmark />
                            {saved.includes(savedKey(r)) ? "Saved" : "Save"}
                          </button>
                        )}
                        <a
                          className="whatsapp"
                          href={
                            "https://wa.me/?text=" +
                            encodeURIComponent(r.title + " " + listingUrl(r))
                          }
                          target="_blank"
                          rel="noopener noreferrer"
                        >
                          <MessageCircle />
                          WhatsApp
                        </a>
                        <button
                          className="share-action"
                          onClick={() => share(r)}
                        >
                          <Share2 />
                          Share
                        </button>
                        {jobs && (
                          <a href={jobPath(r)}>
                            <FileText />
                            Details
                          </a>
                        )}
                      </div>
                    )}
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
      {sharing && (
        <ShareListing
          title={sharing.title}
          url={listingUrl(sharing)}
          close={() => share(undefined)}
        />
      )}
      <Rating />
      <footer className="site-footer">
        <div className="wrap">
          <div className="foot-grid">
            <div>
              <strong>
                <i>
                  <BriefcaseBusiness />
                </i>
                Rwanda<span>Jobs</span>
              </strong>
              <p lang="rw">Umurimo mwiza utangirira hano.</p>
              <p>
                Check deadlines and application instructions on the original
                listing. Never pay to apply for a job.
              </p>
            </div>
            <div>
              <h3>Contact</h3>
              <a href="mailto:ntwaridigabia@gmail.com">
                <Mail />
                ntwaridigabia@gmail.com
              </a>
              <a
                href="https://wa.me/250782765421"
                target="_blank"
                rel="noopener noreferrer"
              >
                <MessageCircle />
                WhatsApp
              </a>
              <a href="mailto:ntwaridigabia@gmail.com?subject=Report%20a%20RwandaJobs%20listing">
                Report a listing <ArrowUpRight />
              </a>
            </div>
            <div>
              <h3>Connect</h3>
              {[
                ["LinkedIn", "https://www.linkedin.com/in/gabriel-ntwari/"],
                ["GitHub", "https://github.com/gabrielntwari"],
                ["X", "https://x.com/ntwari_gabriel"],
              ].map(([label, url]) => (
                <a
                  key={label}
                  href={url}
                  target="_blank"
                  rel="noopener noreferrer"
                >
                  {label}
                  <ArrowUpRight />
                </a>
              ))}
            </div>
            <div>
              <h3>RwandaJobs</h3>
              <Install />
              <a href="/jobs-in-rwanda/">Jobs by location and industry</a>
              <a href={origin + "/alerts"}>Manage alerts</a>
              <a href="/">Find jobs</a>
              <button onClick={() => window.scrollTo(0, 0)}>
                Back to top <ArrowUp />
              </button>
            </div>
          </div>
          <div className="rights">
            <span>
              © {new Date().getUTCFullYear()} Rwanda Jobs Portal. All rights
              reserved.
            </span>
            <span>Built by Gabriel Ntwari</span>
          </div>
        </div>
      </footer>
    </>
  );
}

const slug = (s: string) =>
  s
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .slice(0, 80)
    .replace(/^-|-$/g, "");
function jobPath(r: Row) {
  let id = 2166136261;
  for (const c of r.source_url) id = Math.imul(id ^ c.charCodeAt(0), 16777619);
  return "/opportunity/" + slug(r.title) + "-" + (id >>> 0).toString(36) + "/";
}
