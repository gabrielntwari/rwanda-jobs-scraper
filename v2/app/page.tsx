"use client";
import {prepareRows,dueSoon} from "./feed.mjs";
import ReportBoundary from "./ReportBoundary";
import { Reminders } from "./Reminders";
import ShareListing from "./ShareListing";
import Install from "./Install";
import { usePlanner, extra, matches, recommended } from "./planner";
import { useEffect, useState, useRef } from "react";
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
  return JSON.stringify([listingIdentity(r), r.title, r.company]);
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
  const [scrolled, pin] = useState(false);
  useEffect(()=>{
    const scroll=()=>pin(window.scrollY>350 || !!document.activeElement?.closest(".mini-find"));
    scroll();
    window.addEventListener("scroll",scroll,{passive:true});
    return ()=>window.removeEventListener("scroll",scroll);
  },[]);
  useEffect(()=>{
    if(!expanded)return;
    function escape(e: KeyboardEvent){
      if(e.key==="Escape" && !e.defaultPrevented){
        expand(false);
        document.querySelector<HTMLButtonElement>(".showfilters")?.focus();
      }
    }
    document.addEventListener("keydown",escape);
    return ()=>document.removeEventListener("keydown",escape);
  },[expanded]);
  const manualRefresh = useRef(false);

  const {
    account,
    transfer,
    importing,
    imports,
    ready,
    warning,
    saved,
    applied,
    searches,
    toggle,
  } = usePlanner();
  const [jobView, chooseView] = useState("all");
  const view = page === "jobs" ? jobView : "all";
  const onlySaved = view === "saved";
  const [hydrated, hydrate] = useState(false);
  const [compact, compactMode] = useState(false);
  const [recent, setRecent] = useState<string[]>([]);
  const [more, moreFilters] = useState(false);
  const [brief, briefing] = useState("");
  const [terms, setTerms] = useState<string[]>([]);

  const [help, showHelp] = useState(false);
  const restore = useRef<number | null>(null);
  const remember = () => {
    history.replaceState(
      { ...history.state, rjY: window.scrollY, rjLimit: limit },
      "",
    );
    try {
      sessionStorage.setItem("rj:return", location.pathname + location.search);
    } catch {}
  };
  useEffect(() => {
    const params = new URLSearchParams(location.search);
    const values: Row = {};
    for (const k of [...Object.keys(criteria), ...extra]) {
      const v = params.get(k);
      if (
        v &&
        (k !== "arrangement" || ["Remote", "Hybrid", "On-site"].includes(v))
      )
        values[k] = v;
    }
    set(values);
    search(params.get("q") || "");
    if (params.get("sort") === "new") order("Newest first");
    const mode = params.get("view") || "all";
    if (
      ["saved", "applied", "recent", "matches", "due", "planner"].includes(mode)
    )
      chooseView(mode);
    restore.current = history.state?.rjY ?? null;
    show(history.state?.rjLimit || 24);
    try {
      if(!params.has("sort") && localStorage.getItem("rj:sort")==="Newest first") order("Newest first");
      compactMode(localStorage.getItem("rj:compact") === "1");

      setRecent(JSON.parse(localStorage.getItem("rj:recent") || "[]"));
    } catch {}
    hydrate(true);
  }, []);
  useEffect(() => {
    if (!ready) return;
    const key = new URLSearchParams(location.search).get("report");
    if (
      account.admin &&
      key &&
      ["insights", "archive", "sources"].includes(key)
    ) {
      setFeed(undefined);
      setPage(key as Page);
    }
  }, [ready, account.admin]);
  const params = new URLSearchParams();
  if (q) params.set("q", q);
  for (const [k, v] of Object.entries(filters).sort()) if (v) params.set(k, v);
  if (sort === "Newest first") params.set("sort", "new");
  const searchKey = params.toString();
  useEffect(() => {
    if (!hydrated || !ready) return;
    if (
      page === "jobs" &&
      account.admin &&
      new URLSearchParams(location.search).has("report")
    )
      return;
    const p = new URLSearchParams(searchKey);
    if (view !== "all") p.set("view", view);
    if (page !== "jobs") p.set("report", page);
    history.replaceState(
      history.state,
      "",
      location.pathname + (p.size ? "?" + p : ""),
    );
  }, [view, searchKey, page, hydrated, ready]);
  useEffect(() => {
    if (!feed || !ready || restore.current === null) return;
    if (view === "saved" && !saved.length) return;
    const y = restore.current;
    const id = requestAnimationFrame(() => {
      window.scrollTo(0, y);
      restore.current = null;
    });
    return () => cancelAnimationFrame(id);
  }, [feed, ready]);
  function reset() {
    chooseView("all");
    search("");
    set({});
    show(24);

    setTerms([]);
  }
  function openView(name: string) {
    if (page !== "jobs") {
      location.href = "/?view=" + name;
      return;
    }
    reset();
    chooseView(name);
    expand(false);
    window.scrollTo(0, 0);
  }
  function alertDraft() {
    try {
      sessionStorage.setItem(
        "rj:draft",
        JSON.stringify({
          keywords: q || filters.company,
          locations: filters.district,
          sectors: filters.job_function || filters.industry,
          types: filters.category,
        }),
      );
    } catch {}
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
      for (const k of ["insights", "sources", "archive"])
        localStorage.removeItem("rw2:feed4:" + k);
    } catch {}
    const force = page === "jobs" && manualRefresh.current;
    manualRefresh.current = false;
    // On slow initial connections, show a recent public snapshot while updating.
    const fallback = page==="jobs" && !force && !feed ? window.setTimeout(()=>{
      try {
        const cached = JSON.parse(localStorage.getItem(key)||"null");
        if(!Array.isArray(cached?.rows) || !Number.isFinite(cached.updated) ||
          Date.now()/1000-cached.updated>3600 || ctrl.signal.aborted)return;
        setFeed({...cached,rows:cached.rows.filter((r:Row)=>typeof r?.source_url==="string" && r.source!=="Employer submission")});
        setStatus("Showing recent listings · Updating…");
      }catch{}
    },500):undefined;
    fetch("./api/" + page + (force ? "?refresh=1" : ""), {
      signal: ctrl.signal,
      cache: "no-store",
    })
      .then((r) => {
        if (!r.ok) {
          if (ctrl.signal.aborted) return;
          throw Error();
        }
        return r.json();
      })
      .then((data) => {
        window.clearTimeout(fallback);
        if (ctrl.signal.aborted) return;
        if (!Array.isArray(data?.rows) || !Number.isFinite(data.updated) ||
            data.rows.some((r: Row) => !r || typeof r !== "object" ||
              ((page === "jobs" || page === "archive") && typeof r.source_url !== "string"))) {
          throw Error("Invalid feed");
        }
        setFeed(data);
        setStatus(data.employerFeedUnavailable ? "Employer listings temporarily unavailable" : "");
        try {
          if (page === "jobs") localStorage.setItem(key, JSON.stringify(data));
        } catch {}
      })
      .catch(() => {
        window.clearTimeout(fallback);
        if (ctrl.signal.aborted) return;
        if (page !== "jobs") setFeed(undefined);
        setStatus(page === "jobs" ? "Update unavailable" : "Report unavailable. Check your admin session and refresh.");
        if (page === "jobs") {
          try {
            const saved = JSON.parse(localStorage.getItem(key) || "null");
            if (Array.isArray(saved?.rows) && saved.updated) {
              setFeed(current => current && current.updated > saved.updated ? current : saved);
              setStatus("Update unavailable · Showing saved listings");
            }
          } catch {}
        }
      });
    const reload = () => {
      if (page === "jobs" && document.visibilityState === "visible")
        retry(v => v + 1);
    };
    document.addEventListener("visibilitychange", reload);
    const timer = setInterval(() => retry((v) => v + 1), page === "jobs" ? 60000 : 300000);
    return () => {
      window.clearTimeout(fallback);
      document.removeEventListener("visibilitychange", reload);
      ctrl.abort();
      clearInterval(timer);
    };
  }, [page, refresh]);
  useEffect(() => {
    if (ready && !account.admin && page !== "jobs") {
      setFeed(undefined);
      setPage("jobs");
    }
  }, [ready, account.admin, page]);
  useEffect(() => {
    if (page === "jobs") return;
    const recheck = (e: PageTransitionEvent) => {
      if (e.persisted) location.reload();
    };
    window.addEventListener("pageshow", recheck);
    return () => window.removeEventListener("pageshow", recheck);
  }, [page]);
  const archive = page === "archive";
  const jobs = page === "jobs",
    sources = page === "sources";
  const { rows }: {rows:Row[]} = prepareRows(page, feed?.rows || [], now, false);
  const overview:Row[] = jobs ? prepareRows(page, rows, now, true).rows : [];
  const today = new Date(now + 7200000).toISOString().slice(0, 10);
  const due = dueSoon(page,rows,now,(r:Row)=>saved.includes(savedKey(r)));
  const employers = jobs ? tally(overview, "company").sort(([a],[b]) => a.localeCompare(b)) : [];
  const suggestions = jobs && q.trim().length>=2 ? Array.from(new Set(overview.flatMap(r=>[r.title,r.company]).filter(x=>x?.toLowerCase().includes(q.trim().toLowerCase())))).slice(0,8):[];
  function showResults() {
    const bar = document.querySelector<HTMLElement>(".bar");
    bar?.focus({preventScroll:true});
    bar?.scrollIntoView({block:"start"});
  }
  function browse(next: Row) {
    reset();
    set(next);
    requestAnimationFrame(showResults);
  }
  const matchesCount = !jobs ? 0 : rows.filter((r) => recommended(r, account.prefs)).length;
  const skills = Array.from(
    new Set(
      rows.flatMap((r) => (r.skills_text || "").split(", ")).filter(Boolean),
    ),
  );
  const filtered = rows.filter(
    (r) =>
      (!onlySaved || saved.includes(savedKey(r))) &&
      (view !== "applied" || applied.includes(savedKey(r))) &&
      (view !== "recent" || recent.includes(jobPath(r))) &&
      (view !== "due" || due.includes(r)) &&
      (view !== "matches" || recommended(r, account.prefs)) &&
      (!terms.length ||
        terms.some((t) => r.skills_text?.split(", ").includes(t))) &&
      matches(r, filters, now) &&
      [r.title, r.company, r.Source, r.source, r.skills_text]
        .join(" ")
        .toLowerCase()
        .includes(q.trim().toLowerCase()),
  );
  const {rows:results,alternatives}: {rows:Row[], alternatives:Map<Row,Row[]>} =
    prepareRows(page,filtered,now,view==="all");
  if (jobs && sort === "Closing soon")
    results.sort((a, b) =>
      (a.deadline || "z").localeCompare(b.deadline || "z"),
    );
  if (jobs && sort === "Newest first")
    results.sort((a, b) =>
      (b.posted || b.added || "").localeCompare(a.posted || a.added || ""),
    );
  if (view === "recent")
    results.sort(
      (a, b) => recent.indexOf(jobPath(a)) - recent.indexOf(jobPath(b)),
    );
  const tracker = jobs && view === "planner";
  const bookmarks = tracker
    ? rows.filter((r) => saved.includes(savedKey(r)))
    : [];
  const visited = tracker
    ? recent
        .map((path) => rows.find((r) => jobPath(r) === path))
        .filter((r): r is Row => !!r)
    : [];
  const fields = sources
    ? { Channel: "All channels", "Latest record": "All statuses" }
    : jobs
      ? {
          ...criteria,
          ...(more
            ? {
                company: "All employers",
                education: "Education",
                experience: "Years of experience",
                closing: "Closing within",
                postedWithin: "Posted within",
                arrangement: "Work mode in title",
              }
            : {}),
        }
      : criteria;
  return (
    <>
      <header className={jobs ? "applicant" : ""}>
        <div className="wrap">
          <a className="je-logo" href="./" aria-label="JobEntra home"><img alt="JobEntra" src="./jobentra-dark.svg" width="171" height="36" /></a>
          <nav>
            {(!account.admin || jobs) && (
              <>
                <button
                  aria-pressed={view === "all"}
                  onClick={() => openView("all")}
                >
                  <BriefcaseBusiness />
                  {"Find jobs"}
                </button>
                <a href="/talent/" className="talent-tab">Talent profile</a>
                <button
                  aria-pressed={view === "planner"}
                  onClick={() => openView("planner")}
                >
                  Job tracker
                </button>
                <a href={account.signedIn ? "/alerts" : "/alerts?mode=login"}>
                  {account.signedIn ? "Account" : "Sign in"}
                </a>
              </>
            )}
            {account.admin && <a href="/admin">Admin</a>}
            {account.admin &&
              !jobs &&
              (Object.keys(pages) as Page[]).map((p) => (
                <button
                  key={p}
                  aria-pressed={page === p}
                  onClick={() => {
                    if (p === "jobs") {
                      location.href = "/";
                      return;
                    }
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
            title="Saved jobs"
            aria-pressed={onlySaved}
            onClick={() => openView(onlySaved ? "all" : "saved")}
          >
            <Bookmark /> {"Saved"} {saved.length || ""}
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
          <div className="header-actions">
            <a className="alerts" href={origin + "/alerts"}>
              <Bell /> Job alerts
            </a>
            <a className="post-vacancy" href="/employers/">
              Employers
            </a>
          </div>
        </div>
      </header>
      <main className="wrap">
        {tracker && (
          <>
            <div className="track-intro">
              <div>
                <h1>Job tracker</h1>
                <p>
                  Keep jobs you want to apply for and record applications you’ve
                  submitted.
                </p>
              </div>
              <button onClick={() => openView("all")}>
                Find jobs <Search />
              </button>
            </div>
            {!ready || !feed ? (
              <p role="status">{status || "Loading your tracker…"}</p>
            ) : (
              <>
                <div className="track-cards">
                  {[
                    {
                      key: "saved",
                      name: "Saved jobs",
                      count: bookmarks.length,
                      icon: <Bookmark />,
                      hint: "Select Save on a job card to keep it here.",
                    },
                    {
                      key: "applied",
                      name: "Applications",
                      count: applied.length,
                      icon: <BriefcaseBusiness />,
                      hint: "After applying on the employer’s website, open Details and select Mark applied.",
                    },
                    {
                      key: "recent",
                      name: "Recently viewed",
                      count: visited.length,
                      icon: <Clock />,
                      hint: "Open a job’s Details to add it to your browsing history.",
                    },
                  ].map((item) => (
                    <button
                      key={item.key}
                      onClick={() => openView(item.key)}
                      className="track-tile"
                    >
                      <span>
                        {item.icon}
                        {item.name}
                        <b>{item.count}</b>
                      </span>
                      <span>{item.hint}</span>
                    </button>
                  ))}
                </div>
                {due.length > 0 && (
                  <button
                    className="due-button"
                    onClick={() => openView("due")}
                  >
                    <Clock /> {due.length} saved{" "}
                    {due.length === 1 ? "job closes" : "jobs close"} within 48
                    hours · Review
                  </button>
                )}
                <article className="planner">
                  {bookmarks.length || visited.length ? (
                    <>
                      <h2>
                        {bookmarks.length
                          ? "Saved jobs"
                          : "Pick up where you left off"}
                      </h2>
                      {(bookmarks.length ? bookmarks : visited)
                        .slice(0, 4)
                        .map((r) => (
                          <a
                            className="track-link"
                            href={jobPath(r)}
                            key={savedKey(r)}
                            onClick={remember}
                          >
                            <div>
                              {r.title}
                              <span>
                                {[
                                  r.company,
                                  r.district,
                                  r.deadline &&
                                    "Apply by " + r.deadline.slice(0, 10),
                                ]
                                  .filter(Boolean)
                                  .join(" · ")}
                              </span>
                            </div>
                            <ArrowUpRight />
                          </a>
                        ))}
                      <button
                        onClick={() =>
                          openView(bookmarks.length ? "saved" : "recent")
                        }
                      >
                        View all {bookmarks.length ? "saved" : "recent"} jobs
                      </button>
                    </>
                  ) : applied.length ? (
                    <button onClick={() => openView("applied")}>
                      Review application history
                    </button>
                  ) : (
                    <>
                      <h2>Save your first job</h2>
                      <p>
                        Browse open roles and tap the bookmark on one you like.
                        Your shortlist will appear here.
                      </p>
                      <button onClick={() => openView("all")}>
                        Browse open jobs
                      </button>
                    </>
                  )}
                  <p>
                    {account.verified
                      ? "Your saved jobs, applications and searches sync across devices."
                      : "Your tracker is stored on this device."}{" "}
                    {!account.verified && (
                      <a
                        className="sync-link"
                        href={
                          account.signedIn ? "/alerts" : "/alerts?mode=login"
                        }
                      >
                        {account.signedIn ? "Verify your email" : "Sign in"} to
                        sync your tracker
                      </a>
                    )}
                  </p>
                  {account.verified && imports.length > 0 && (
                    <button disabled={importing} onClick={transfer}>
                      Copy {imports.length} guest bookmarks from this device
                      into my account
                    </button>
                  )}
                </article>
                <article className="planner track-extras">
                  <h2>Search tools</h2>
                  <details open={searches.length > 0}>
                    <summary>Saved searches ({searches.length})</summary>
                    {!searches.length && (
                      <p>Search or filter jobs, then choose Save search.</p>
                    )}
                    {searches.map((s) => (
                      <div key={s} className="tools">
                        <a href={"/?" + s}>
                          {Array.from(new URLSearchParams(s).values()).join(
                            " · ",
                          )}
                        </a>
                        <button onClick={() => toggle(s, "search")}>
                          Remove
                        </button>
                      </div>
                    ))}
                  </details>
                  <details>
                    <summary>Match skills from your CV</summary>
                    <p>
                      Paste relevant skills only. Text stays in this tab.
                      Matches use keywords mentioned in listings.
                    </p>
                    <textarea
                      aria-label="CV skills"
                      placeholder="Excel, Python, project management…"
                      onChange={(e) => {
                        const text = e.target.value.toLowerCase();
                        setTerms(skills.filter((w) => text.includes(w)));
                      }}
                    />
                    {terms.length > 0 && <p>{terms.join(" · ")}</p>}
                  </details>
                  <div className="tools">
                    {account.prefs?.types && (
                      <button onClick={() => openView("matches")}>
                        My matches ({matchesCount})
                      </button>
                    )}
                    <a href="/alerts">Manage job alerts</a>
                  </div>
                </article>
              </>
            )}
            {warning && <p>{warning}</p>}
          </>
        )}
        {!tracker && (
          <>
            {jobs && view !== "all" && (
              <button className="density" onClick={() => openView("planner")}>
                ← Job tracker
              </button>
            )}
            {jobs && <>
              <datalist id="job-hints">{suggestions.map(v=><option key={v} value={v}/>)}</datalist>
              {scrolled && !expanded && <form className="mini-find" role="search" onSubmit={e=>{e.preventDefault();showResults()}}>
                <input type="search" aria-label="Search listings" list="job-hints" placeholder="Title or company" value={q} onChange={e=>{search(e.target.value);show(24)}}/>
                <button aria-label="Show results"><Search/> {results.length}</button>
                <button type="button" onClick={()=>{
                  if(matchMedia("(max-width:940px)").matches) expand(true);
                  window.scrollTo(0,0);
                  requestAnimationFrame(()=>document.querySelector<HTMLElement>(".filters :is(.showfilters[aria-expanded=true],input)")?.focus());
                }}><SlidersHorizontal/> Filters</button>
              </form>}
            </>}
            <section className={jobs ? "finder discovery" : "finder"}>
              <div>
                <h1>{jobs ? <>Your next move <em>starts here.</em></> : pages[page]}</h1>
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
              <form className="search" role="search" onSubmit={e => {e.preventDefault();showResults();}}>
                <Search />{" "}
                <input
                  type="search"
                  aria-label="Search"
                  list={jobs ? "job-hints":undefined}
                  placeholder={
                    sources
                      ? "Search sources…"
                      : jobs || archive
                        ? "Title, company, skill"
                        : "Search employers…"
                  }
                  value={q}
                  onChange={(e) => {
                    search(e.target.value);
                    show(24);
                  }}
                />
                {jobs && <button type="submit">Search</button>}
              </form>
              {jobs && feed && <div className="market-links">
                <button onClick={() => browse({addedToday:"Today"})}><i aria-hidden="true"/><b>{prepareRows(page,rows.filter(r=>r.added===today),now,true).rows.length}</b> New today</button>
                <button onClick={() => browse({closing:"Today"})}><i aria-hidden="true"/><b>{overview.filter(r=>matches(r,{closing:"Today"},now)).length}</b> Closing today</button>
                <button onClick={() => browse({})}><BriefcaseBusiness/><b>{overview.length}</b> Open opportunities</button>
                <label><Building2/><b>{employers.length}</b> Employers <ChevronDown/>
                  <select aria-label="Browse jobs by employer" value="" onChange={e=>browse(e.target.value ? {company:e.target.value} : {})}>
                    <option value="" disabled>Choose an employer</option>
                    {employers.map(([name,count])=><option key={name} value={name}>{name} ({count})</option>)}
                  </select>
                </label>
              </div>}
            </section>
            {jobs && (
              <>
                <div className="quick">
                  {[
                    "",
                    "Employment",
                    "Internship",
                    "Tender",
                    "Consultancy",
                    "Scholarship",
                    "Training",
                  ].map((kind, i) => (
                    <button
                      key={kind}
                      aria-pressed={(filters.category || "") === kind}
                      onClick={() => {
                        set({ ...filters, category: kind });
                        show(24);
                      }}
                    >
                      {
                        [
                          "All",
                          "Jobs",
                          "Internships",
                          "Tenders",
                          "Consultancies",
                          "Scholarships",
                          "Training",
                        ][i]
                      }
                    </button>
                  ))}
                </div>
              </>
            )}
            <div className="filters" data-expanded={expanded}>
              <button
                className="showfilters"
                aria-expanded={expanded}
                onClick={() => expand(!expanded)}
              >
                <SlidersHorizontal /> {expanded?"Close filters":"Filters"}{" "}
                {Object.values(filters).filter(Boolean).length || ""}
                <ChevronDown />
              </button>
              {Object.entries(fields).map(([k, label]) => {
                const counts = new Map(tally(rows, k));
                if (
                  k === "closing" ||
                  k === "postedWithin" ||
                  k === "arrangement"
                )
                  for (const val of k === "arrangement"
                    ? ["Remote", "Hybrid", "On-site"]
                    : ["Today", "3 days", "7 days", "30 days"])
                    counts.set(
                      val,
                      rows.filter((r) => matches(r, { [k]: val }, now)).length,
                    );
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
              {jobs && (
                <button onClick={() => moreFilters(!more)}>
                  {more ? "Less" : "More filters"}
                </button>
              )}
              {expanded && (
                <button className="showfilters" onClick={() => {expand(false);requestAnimationFrame(showResults)}}>
                  Show {results.length} results
                </button>
              )}
              <button onClick={reset}>
                <RotateCcw />
                Reset
              </button>
            </div>
            {jobs && (
              <>
                <div className="tools">
                  {Object.entries(filters)
                    .filter(([, v]) => v)
                    .map(([k, v]) => (
                      <button
                        key={k}
                        onClick={() => set({ ...filters, [k]: "" })}
                      >
                        {k === "addedToday" ? "New " : k === "closing"
                          ? "Closing "
                          : k === "postedWithin"
                            ? "Posted "
                            : ""}
                        {v} ×
                      </button>
                    ))}
                  {searchKey && (
                    <>
                      <button
                        disabled={!ready}
                        onClick={() => toggle(searchKey, "search")}
                      >
                        {searches.includes(searchKey)
                          ? "Remove saved search"
                          : "Save search"}
                      </button>
                      <button
                        onClick={async () => {
                          try {
                            await navigator.clipboard.writeText(location.href);
                            briefing("Search link copied");
                          } catch {
                            briefing("Copy the address from your browser");
                          }
                        }}
                      >
                        Copy search link
                      </button>
                      <a href="/alerts" onClick={alertDraft}>
                        Create alert
                      </a>
                    </>
                  )}
                  {brief && <span role="status">{brief}</span>}
                </div>
                {view === "applied" && (
                  <article>
                    <h3>Application history</h3>
                    {applied.map((key) => {
                      try {
                        const [, title, company] = JSON.parse(key);
                        return (
                          <div key={key} className="tools">
                            {String(title)} · {String(company || "")}
                            <button onClick={() => toggle(key, "applied")}>
                              Remove
                            </button>
                          </div>
                        );
                      } catch {
                        return null;
                      }
                    })}
                    <p>
                      Use Mark applied in Details after you submit your
                      application. Open listings appear below.
                    </p>
                  </article>
                )}
                {view === "matches" && !account.prefs?.types && (
                  <p>
                    <a href="/alerts">
                      Set your preferences to see recommended jobs
                    </a>
                  </p>
                )}
              </>
            )}
          </>
        )}
        {(!tracker || terms.length > 0) && (
          <>
            <div className="bar" role="status" tabIndex={-1}>
              <h2>
                {onlySaved
                  ? "Saved listings"
                  : jobs
                    ? (
                        {
                          applied: "Open applications",
                          recent: "Recently viewed",
                          matches: "My matches",
                          due: "Closing within 48 hours",
                          planner: terms.length
                            ? "Skills matches"
                            : "Open opportunities",
                        } as Row
                      )[view] || "Open opportunities"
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
                    choose={v=>{order(v);try{localStorage.setItem("rj:sort",v)}catch{}}}
                  />
                  <ChevronDown />
                </label>
              )}
              {jobs && (
                <button
                  className="density"
                  onClick={() => {
                    compactMode(!compact);
                    try {
                      localStorage.setItem("rj:compact", compact ? "0" : "1");
                    } catch {}
                  }}
                >
                  {compact ? "Cards" : "List"}
                </button>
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
                onClick={() => { manualRefresh.current = true; retry(v => v + 1); }}
              >
                <RefreshCw />
              </button>
            </div>
            {jobs && feed && <div className="feed-stamp"><span>Updated {fmt.format(new Date(feed.updated*1000))} CAT</span>{recent.length>0 && view!=="recent" && <button onClick={()=>openView("recent")}>Recently viewed</button>}{now-feed.updated*1000>7200000 && <b>Updates delayed · Verify deadlines at the source</b>}</div>}
            {jobs && !feed && (status==="Loading…" || !status) && <div className="loading-grid" aria-hidden="true"><i/><i/><i/></div>}
            {warning}
            {onlySaved && (
              <p>
                Open listings you have saved. Select the bookmark on any listing
                to add or remove it.
              </p>
            )}
            {feed && !results.length && (
              <article>
                {view === "saved" && !saved.length
                  ? "Choose Save on a job card to keep it here."
                  : view === "recent" && !recent.length
                    ? "Open a vacancy’s Details to see it here."
                    : view === "applied"
                      ? "No tracked applications have open listings here."
                      : "No matches. Try clearing a filter or changing your search."}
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
                          [
                            "Employers",
                            "Locations",
                            "Industries",
                            "Job functions",
                          ][i]
                        }
                      </article>
                    ),
                  )}
                </div>
                <ReportBoundary key={feed!.updated}>
                <Insights
                  rows={results}
                  updated={feed!.updated}
                  tally={tally}
                />
                </ReportBoundary>
              </>
            ) : (
              <>
                <div
                  className={compact && jobs ? "grid compact" : "grid"}
                  onClickCapture={remember}
                >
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
                      <article key={savedKey(r)} className="job" data-saved={saved.includes(savedKey(r))} data-applied={applied.includes(savedKey(r))}>
                        <div className="line">
                          <h3 title={r.title}>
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
                          {jobs && applied.includes(savedKey(r)) && <small className="applied-label">Applied</small>}
                          {jobs && r.posted === today && (
                            <small>Posted today</small>
                          )}
                          {jobs && r.deadline?.startsWith(today) && (
                            <small className="urgent">Closing today</small>
                          )}
                          {jobs &&
                            r.deadline?.startsWith(
                              new Date(now + 93600000)
                                .toISOString()
                                .slice(0, 10),
                            ) && <small>Closing tomorrow</small>}
                          {alternatives.has(r) && <details className="other-sources"><summary>Also listed on {alternatives.get(r).length} other {alternatives.get(r).length===1?"site":"sites"}</summary>
                           {alternatives.get(r).map((alt:Row)=><a key={alt.source_url} href={alt.source_url} target="_blank" rel="noopener noreferrer">{alt.source} · {alt.category} ↗</a>)}</details>}
                          {r.district && (
                            <span>
                              <MapPin />
                              {r.district}
                            </span>
                          )}
                          {cardValue(r.industry)!=="-" && <span>
                            <Building2 />
                            Industry <em>{cardValue(r.industry)}</em>
                          </span>}
                          {r.category !== "Tender" && cardValue(r.job_function)!=="-" && (
                            <span>
                              <Tags />
                              Job function <em>{cardValue(r.job_function)}</em>
                            </span>
                          )}
                          {r.category !== "Tender" && cardValue(r.experience)!=="-" && (
                            <span>
                              <Clock />
                              Experience{" "}
                              <em>
                                {r.experience
                                  ? /^[0-9+–. -]+$/.test(r.experience)
                                    ? r.experience +
                                      (r.experience === "1"
                                        ? " year"
                                        : " years")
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
                                  ? "Archived · Deadline " +
                                    r.deadline.slice(0, 10)
                                  : "Archived · Listed " +
                                    (r.listed || r.added)}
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
                              {archive ? "Original source" : r.source_url.startsWith("https://careers.mtn.co.rw/#:~:text=") ? "Find on MTN" : "View & apply"}{" "}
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
                                disabled={!ready}
                                onClick={() => toggle(savedKey(r))}
                              >
                                <Bookmark />
                                {saved.includes(savedKey(r)) ? "Saved" : "Save"}
                              </button>
                            )}
                            <button
                              className="share-action"
                              onClick={() => share(r)}
                            >
                              <Share2 />
                              {"Share"}
                            </button>
                            {jobs && (
                              <a href={jobPath(r)}>
                                <FileText />
                                {"Details"}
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
          </>
        )}
        {jobs && (
          <Reminders
            due={due}
            visible={(tracker || onlySaved) && saved.length > 0}
          />
        )}
      </main>
      {jobs && scrolled && !expanded && <button className="desktop-top" aria-label="Back to top" onClick={()=>window.scrollTo(0,0)}>↑</button>}
      {sharing && (
        <ShareListing
          title={sharing.title}
          url={listingUrl(sharing)}
          close={() => share(undefined)}
        />
      )}
      {jobs && (
        <div className="dock" data-view={view}>
          {scrolled && !expanded && <button className="to-top" aria-label="Back to top" onClick={()=>window.scrollTo(0,0)}>↑</button>}
          <button onClick={() => openView("all")}>{"Jobs"}</button>
          <button
            onClick={() => {
              if (tracker) openView("all");
              requestAnimationFrame(() =>
                document
                  .querySelector<HTMLInputElement>(".search input")
                  ?.focus(),
              );
            }}
          >
            {"Search"}
          </button>
          <button onClick={() => openView("saved")}>{"Saved"}</button>
          <a href="/alerts">{"Alerts"}</a>
          <a href="/talent/">Profile</a>
          <button onClick={() => openView("planner")}>Tracker</button>
        </div>
      )}
      <Rating />
      <footer className="site-footer">
        <div className="wrap">
          <div className="foot-grid">
            <div>
              <a className="je-logo" href="./" aria-label="JobEntra home"><img alt="JobEntra" src="./jobentra-dark.svg" width="171" height="36" /></a>

              <p>
                Check deadlines and application instructions on the original
                listing. Never pay to apply for a job.
              </p>
            </div>
            <div>
              <h3>Contact</h3>
              <a href="mailto:rwandajobsalerts@gmail.com">
                <Mail />
                rwandajobsalerts@gmail.com
              </a>
              <a
                href="https://wa.me/250782765421"
                target="_blank"
                rel="noopener noreferrer"
              >
                <MessageCircle />
                WhatsApp
              </a>
              <a href="mailto:rwandajobsalerts@gmail.com?subject=Report%20a%20JobEntra%20listing">
                Report a listing <ArrowUpRight />
              </a>
              <a href="/content-removal/">Content Removal Policy</a>
            </div>
            <div>
              <h3>Connect</h3>
              {[
                ["LinkedIn", "https://www.linkedin.com/company/jobentrarw"],
                ["Facebook", "https://www.facebook.com/profile.php?id=61598052688329"],
                ["Instagram", "https://www.instagram.com/jobentrarw"],
                ["X", "https://x.com/JobEntrarw"],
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
              <h3>JobEntra</h3>
              <a href="/vacancies">Submit a vacancy</a>
              <Install />
              <button onClick={() => showHelp(true)}>
                Help, privacy & terms
              </button>
              <a href={origin + "/alerts"}>Manage alerts</a>
              <a href="/">Find jobs</a>
              <button onClick={() => window.scrollTo(0, 0)}>
                Back to top <ArrowUp />
              </button>
            </div>
          </div>
          <div className="rights">
            <span>
              © {new Date().getUTCFullYear()} JobEntra. All rights
              reserved.
            </span>
            <span>Built by GN</span>
          </div>
        </div>
      </footer>
      {help && (
        <dialog
          className="share-listing"
          aria-label="JobEntra help"
          ref={(el) => {
            if (el && !el.open) el.showModal();
          }}
          onClose={() => showHelp(false)}
        >
          <h2>About JobEntra</h2>
          <p>RwandaJobs is now JobEntra. Your existing account and saved jobs still work here.</p>
          <p>
            We collect public vacancies and tenders from employers and job
            boards, group matching listings and link to the original source.
            Categories and deadlines can be incomplete.
          </p>
          <h3>How do I apply?</h3>
          <p>
            Check the official listing and follow its instructions. Saving or
            marking a role applied never submits an application. Never pay for
            recruitment.
          </p>
          <h3>Privacy and terms</h3>
          <p>Authorized administrators can review profiles saved online. Sharing is optional. Check your CV preview before sharing contact details. Saving a new version revokes previous access, but cannot recall downloaded copies.</p>
          <p>
            Guest saves and recent views stay on this device. Verified accounts
            sync saved searches, applications and bookmarks. Your email and
            preferences support account access and optional alerts. Manage or
            delete your account in Job alerts. External sites have their own
            terms. Check dates before applying.
          </p>
          <h3>Employers</h3>
          <p>
            Use a verified account to submit your official posting link,
            employer, role, location and deadline for review. Publication is
            subject to verification.
          </p>
          <a href="mailto:rwandajobsalerts@gmail.com">Contact JobEntra</a>
          <button className="copy-listing" onClick={() => showHelp(false)}>
            Close
          </button>
        </dialog>
      )}
    </>
  );
}

const slug = (s: string) =>
  s
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .slice(0, 80)
    .replace(/^-|-$/g, "");
// Preserve existing bookmarks and shared paths when adding MIFOTRA deep links.
function listingIdentity(r: Row) {
  return r.source_url.startsWith("https://recruitment.mifotra.gov.rw/?q=")
    ? "https://recruitment.mifotra.gov.rw"
    : r.source_url;
}
function jobPath(r: Row) {
  let id = 2166136261;
  for (const c of listingIdentity(r)) id = Math.imul(id ^ c.charCodeAt(0), 16777619);
  return "/opportunity/" + slug(r.title) + "-" + (id >>> 0).toString(36) + "/";
}
