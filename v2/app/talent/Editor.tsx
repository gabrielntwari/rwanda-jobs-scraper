"use client";
import Draft from "./Draft";
import { cvChecks } from "./checks.mjs";
import { useEffect, useState, useRef } from "react";
import {
  GraduationCap,
  UserRound,
  BriefcaseBusiness,
  Languages,
  FolderOpen,
  Trophy,
  BookOpen,
  Users,
  HeartHandshake,
  Contact,
  ShieldCheck,
  Award,
  Lightbulb,
  Plus,
  Trash2,
  ArrowRight,
  Download,
  Upload,
  Printer,
  Check,
  ChevronLeft,
} from "lucide-react";
import institutions from "./institutions.json";
import locations from "./locations.json";
const { hli, schools } = institutions;
const { countries, districts } = locations;
const sections = [
  ["overview", "Overview", UserRound],
  ["education", "Education", GraduationCap],
  ["experience", "Experience", BriefcaseBusiness],
  ["skills", "Skills", Lightbulb],
  ["languages", "Languages", Languages],
  ["certificates", "Certifications", Award],
  ["projects", "Projects", FolderOpen],
  ["awards", "Awards & Honors", Trophy],
  ["publications", "Publications & Research", BookOpen],
  ["memberships", "Professional Memberships", Users],
  ["volunteering", "Volunteering & Leadership", HeartHandshake],
  ["references", "References", Contact],
] as const;
type Key = (typeof sections)[number][0];
type Row = Record<string, string>;
type Data = Record<Key, Row[]>;
const empty = (): Data => ({
  overview: [{}],
  education: [],
  experience: [],
  skills: [],
  languages: [],
  certificates: [],
  projects: [],
  awards: [],
  publications: [],
  memberships: [],
  volunteering: [],
  references: [],
});
const years = Array.from({ length: 100 }, (_, i) =>
  String(new Date().getFullYear() - i),
);
const levels = [
  "Primary",
  "Secondary",
  "TVET",
  "Advanced diploma",
  "Diploma",
  "Bachelor’s degree",
  "Postgraduate diploma",
  "Master’s degree",
  "Doctorate",
  "Other higher education",
];
const isSchool = (r: Row) => levels.slice(0, 3).includes(r.level);
const localCollege = (r: Row) => r.country === "Rwanda" && !isSchool(r);
const fields: Record<Key, string[]> = {
  overview: [
    "name",
    "headline",
    "phone",
    "email",
    "address",
    "summary",
    "availability",
    "work",
    "role",
    "district",
    "portfolio",
  ],
  education: [
    "level",
    "country",
    "institution",
    "field",
    "start",
    "end",
    "status",
  ],
  experience: ["title", "company", "start", "end", "status", "description"],
  skills: ["skill", "proficiency"],
  languages: ["language", "fluency"],
  certificates: ["name", "issuer", "year"],
  projects: ["name", "url", "description"],
  awards: ["award", "issuer", "year", "description"],
  publications: ["publication", "authors", "publisher", "published", "link"],
  memberships: ["organization", "membership", "start", "status", "end"],
  volunteering: [
    "position",
    "organization",
    "start",
    "status",
    "end",
    "description",
  ],
  references: ["referee", "position", "organization", "email", "phone"],
};
const labels: Record<string, string> = {
  name: "Full name",
  headline: "Professional headline",
  phone: "Phone number",
  email: "CV email",
  address: "Address (city, country)",
  district: "District (private, excluded from CV)",
  summary: "Professional summary",
  availability: "Availability",
  work: "Work arrangement",
  role: "Preferred role",
  portfolio: "Portfolio or LinkedIn URL",
  level: "Qualification",
  country: "Country of study",
  institution: "Institution",
  field: "Field of study",
  start: "Start year",
  end: "End year",
  status: "Status",
  title: "Job title",
  company: "Employer",
  description: "Responsibilities and achievements",
  skill: "Skill",
  proficiency: "Proficiency",
  language: "Language",
  fluency: "Fluency",
  issuer: "Issued by",
  year: "Year awarded",
  award: "Award title",
  publication: "Publication title",
  authors: "Authors",
  publisher: "Journal or publisher",
  published: "Publication date",
  link: "DOI or URL",
  organization: "Organization",
  membership: "Membership level",
  position: "Position or role",
  referee: "Full name",
  url: "Project URL",
};
const options: Record<string, string[]> = {
  country: countries,
  district: [...districts, "Outside Rwanda"],
  level: levels,
  start: years,
  end: years,
  year: years,
  availability: [
    "Available now",
    "Within 2 weeks",
    "Within 1 month",
    "Within 3 months",
    "Open to offers",
    "Unavailable",
  ],
  work: ["On-site", "Hybrid", "Remote", "Flexible"],
  proficiency: ["Beginner", "Intermediate", "Advanced", "Expert"],
  fluency: ["Basic", "Conversational", "Professional", "Fluent", "Native"],
};
const suggestions: Record<string, string[]> = {
  language: [
    "Kinyarwanda",
    "English",
    "French",
    "Kiswahili",
    "Kirundi",
    "Arabic",
    "Chinese",
    "German",
    "Spanish",
    "Rwandan Sign Language",
  ],
  skill: [
    "Accounting",
    "Communication",
    "Customer service",
    "Data analysis",
    "Digital marketing",
    "Excel",
    "Financial reporting",
    "Leadership",
    "Monitoring and evaluation",
    "Project management",
    "Python",
    "Research",
    "SQL",
    "Teaching",
  ],
  field: [
    "Accounting",
    "Agriculture",
    "Business administration",
    "Civil engineering",
    "Computer science",
    "Data science",
    "Economics",
    "Education",
    "Engineering",
    "Finance",
    "Health sciences",
    "Law",
    "Management",
    "Medicine",
    "Nursing",
    "Public health",
    "Statistics",
  ],
};
function clean(input: Data) {
  const d = empty();
  for (const [k] of sections) {
    if (
      !Object.hasOwn(input, k) &&
      [
        "awards",
        "publications",
        "memberships",
        "volunteering",
        "references",
      ].includes(k)
    )
      continue;
    if (
      !Array.isArray(input[k]) ||
      input[k].length > 40 ||
      (k === "overview" && input[k].length !== 1)
    )
      throw Error();
    d[k] = input[k].map((row) => {
      const r: Row = {};
      for (const [key, v] of Object.entries(row)) {
        if (
          !fields[k].includes(key) ||
          typeof v !== "string" ||
          v.length > (["summary", "description"].includes(key) ? 1500 : 200)
        )
          throw Error();
        r[key] = v;
      }
      if (
        k === "education" &&
        localCollege(r) &&
        r.institution &&
        !hli.includes(r.institution)
      )
        throw Error();
      return r;
    });
  }
  return d;
}
function headlineFor(profile: Data) {
  return (
    profile.overview[0].headline?.trim() ||
    profile.experience
      .find(
        (r) =>
          (r.status === "Current" || r.end === "Present") && r.title?.trim(),
      )
      ?.title?.trim()
  );
}
const standardOrder: Key[] = [
  "experience",
  "education",
  "skills",
  "languages",
  "certificates",
  "projects",
  "awards",
  "publications",
  "memberships",
  "volunteering",
  "references",
];
function CV({
  customOrder,
  profile,
  educationFirst = false,
  references = true,
}: {
  profile: Data;
  customOrder?: Key[];
  educationFirst?: boolean;
  references?: boolean;
}) {
  const person = profile.overview[0];
  const order =
    customOrder ||
    (educationFirst
      ? ["education" as Key, "experience" as Key, ...standardOrder.slice(2)]
      : standardOrder);
  return (
    <div className="resume">
      <div className="cv-heading">
        <h1>{person.name || "Your name"}</h1>
        {headlineFor(profile) && <strong>{headlineFor(profile)}</strong>}
        <div className="contact-row">
          {[person.email, person.phone, person.address, person.portfolio]
            .filter((v) => v?.trim())
            .map((v, i) => (
              <span key={i}>{v}</span>
            ))}
        </div>
      </div>
      {person.summary && (
        <div>
          <h2>Professional summary</h2>
          <p>{person.summary}</p>
        </div>
      )}
      {order.map((k) => {
        if (k === "references" && !references) return null;
        const rows = profile[k].filter((r) => r[fields[k][0]]?.trim());
        if (!rows.length) return null;
        const compact = k === "skills" || k === "languages";
        return (
          <div key={k}>
            <h2>{sections.find(([id]) => id === k)?.[1]}</h2>
            <div className={compact ? "compact" : ""}>
              {rows.map((r, i) => {
                const dates =
                  r.year ||
                  r.published ||
                  [r.start, r.end || (r.status === "Current" && "Present")]
                    .filter(Boolean)
                    .join(" – ");
                const details = [
                  r.institution,
                  r.country,
                  r.company,
                  r.issuer,
                  r.authors,
                  r.publisher,
                  r.link,
                  k === "references" && r.position,
                  k !== "memberships" && r.organization,
                  r.membership,
                  r.email,
                  r.phone,
                  r.proficiency,
                  r.fluency,
                  r.url,
                  k === "education" && r.status === "In progress" && r.status,
                ]
                  .filter(Boolean)
                  .join(" · ");
                const lines =
                  r.description
                    ?.split(/\n+|[•●▪]/)
                    .map((v) => v.replace(/^\s*[-–*]\s+/, "").trim())
                    .filter(Boolean) || [];
                return (
                  <div key={i} className="cv-entry">
                    <div className="cv-line">
                      <strong>
                        {[r[fields[k][0]], r.field].filter(Boolean).join(" · ")}
                      </strong>
                      {dates && <time>{dates}</time>}
                    </div>
                    {details && <div className="cv-meta">{details}</div>}
                    {lines.length > 1 ? (
                      <ul>
                        {lines.map((l, j) => (
                          <li key={j}>{l}</li>
                        ))}
                      </ul>
                    ) : lines.length === 1 ? (
                      <p>{lines[0]}</p>
                    ) : null}
                  </div>
                );
              })}
            </div>
          </div>
        );
      })}
    </div>
  );
}
async function requestTalent(
  action: string,
  params: Record<string, unknown> = {},
) {
  const res = await fetch("/api/talent", {
    method: "POST",
    cache: "no-store",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ action, ...params }),
  });
  if (!res.ok) throw Error();
  const a = await res.json();
  if (a.signedIn === false || a.verified === false) throw Error();
  return a;
}
type Employer = {
  id: string;
  email: string;
  company: string;
  enabled: boolean;
};
export function Directory({
  admin,
  recruiter,
  expanded = false,
}: {
  admin: boolean;
  recruiter: boolean;
  expanded?: boolean;
}) {
  const [keys, setKeys] = useState<string[]>([]);
  const [picks, pick] = useState<string[]>([]);
  const [compare, display] = useState<Data[]>([]);
  async function comparePicks() {
    loading(true);
    try {
      const a = await requestTalent("compare", { keys: picks });
      const matches = a.list.map((v: { cv: Data }) => clean(v.cv));
      display(matches);
      pick(a.list.map((v: { key: string }) => v.key));
      say(
        matches.length !== picks.length
          ? "Changed or unavailable CVs were removed from the shortlist."
          : "",
      );
      if (matches.length !== picks.length) list([]);
    } catch {
      pick([]);
      display([]);
      list([]);
      say("Unable to confirm access. Search again.");
    } finally {
      loading(false);
    }
  }
  const [people, list] = useState<Data[]>([]),
    [employers, accounts] = useState<Employer[]>([]),
    [filters, setFilters] = useState({
      query: "",
      skill: "",
      language: "",
      level: "",
    }),
    [busy, loading] = useState(false),
    [offset, page] = useState(0),
    [more, next] = useState(false),
    [notice, say] = useState("");
  function change(values: typeof filters) {
    display([]);
    setFilters(values);
    list([]);
    next(false);
    page(0);
    say("");
  }
  async function run(start: number, employer?: Employer) {
    if (busy) return;
    loading(true);
    try {
      display([]);
      say("Loading…");
      if (start < 0) {
        if (employer)
          await requestTalent("permission", {
            id: employer.id,
            enabled: !employer.enabled,
          });
        const a = await requestTalent("employers");
        accounts(a.list);
        say(a.list.length ? "" : "No eligible employers.");
      } else {
        const a = await requestTalent("browse", { ...filters, offset: start });
        setKeys(a.list.map((v: { key: string }) => v.key));
        list(a.list.map((v: { cv: Data }) => clean(v.cv)));
        page(start);
        next(a.more);
        say(
          a.list.length
            ? `Showing ${start + 1}–${start + a.list.length} of ${a.total ?? start + a.list.length} shared profiles · Recently updated first`
            : "No shared profiles match. Clear a filter or try fewer keywords.",
        );
      }
    } catch {
      list([]);
      accounts([]);
      pick([]);
      next(false);
      page(0);
      say("Access unavailable. Sign in again and check your permissions.");
    } finally {
      loading(false);
    }
  }
  return (
    <details className="sharing" open={expanded || undefined}>
      <summary>{recruiter ? "Find talent" : "Employer access"}</summary>
      {admin && (
        <>
          <p>
            Verify the employer’s identity and hiring authority before granting
            directory access.
          </p>
          <button onClick={() => run(-1)}>Review employer access</button>
          {employers.map((e) => (
            <p key={e.id}>
              {e.company} · {e.email}{" "}
              <button
                onClick={() => {
                  if (
                    confirm(
                      (e.enabled ? "Revoke" : "Grant") +
                        " access for " +
                        e.email +
                        "?",
                    )
                  )
                    run(-1, e);
                }}
              >
                {e.enabled ? "Revoke" : "Grant access"}
              </button>
            </p>
          ))}
        </>
      )}
      {recruiter && (
        <>
          <form
            className="talent-search"
            onSubmit={(e) => {
              e.preventDefault();
              run(0);
            }}
          >
            <p>
              Each word must appear somewhere in the shared CV. Leave all fields
              blank to browse everyone who opted in.
            </p>
            <fieldset disabled={busy}>
              <label>
                Keywords
                <input
                  aria-label="Search talent"
                  maxLength={100}
                  placeholder="e.g. analyst SQL"
                  value={filters.query}
                  onChange={(e) =>
                    change({ ...filters, query: e.target.value })
                  }
                />
              </label>
              <label>
                Skill
                <input
                  list="skill-options"
                  maxLength={100}
                  placeholder="Any skill"
                  value={filters.skill}
                  onChange={(e) =>
                    change({ ...filters, skill: e.target.value })
                  }
                />
              </label>
              <label>
                Qualification
                <select
                  value={filters.level}
                  onChange={(e) =>
                    change({ ...filters, level: e.target.value })
                  }
                >
                  <option value="">Any qualification</option>
                  {levels.map((v) => (
                    <option key={v}>{v}</option>
                  ))}
                </select>
              </label>
              <label>
                Language
                <input
                  list="language-options"
                  maxLength={100}
                  placeholder="Any language"
                  value={filters.language}
                  onChange={(e) =>
                    change({ ...filters, language: e.target.value })
                  }
                />
              </label>
              {["skill", "language"].map((key) => (
                <datalist id={key + "-options"} key={key}>
                  {suggestions[key].map((v) => (
                    <option key={v} value={v} />
                  ))}
                </datalist>
              ))}
            </fieldset>
            <button disabled={busy} className="primary">
              Search talent
            </button>
            <button
              disabled={busy}
              type="button"
              onClick={() =>
                change({ query: "", skill: "", language: "", level: "" })
              }
            >
              Clear filters
            </button>
          </form>
          <p role="status">{notice}</p>
          {picks.length > 0 && (
            <div className="shortlist">
              <strong>Shortlisted · {picks.length} of 3</strong>
              <p>Only in this page. Refresh to clear your selection.</p>
              <button disabled={busy} onClick={comparePicks}>
                Review shortlist
              </button>
              <button
                disabled={busy}
                onClick={() => {
                  pick([]);
                  display([]);
                }}
              >
                Clear shortlist
              </button>
              <div className="compare-grid">
                {compare.map((p, i) => (
                  <div key={i}>
                    <strong>{p.overview[0].name}</strong>
                    <p>{headlineFor(p)}</p>
                    {(
                      [
                        "experience",
                        "education",
                        "skills",
                        "languages",
                      ] as Key[]
                    ).map((k) => (
                      <div key={k}>
                        <b>{sections.find(([id]) => id === k)?.[1]}</b>
                        <p>
                          {p[k]
                            .map((r) =>
                              [
                                r[fields[k][0]],
                                r.field,
                                r.company,
                                r.fluency,
                                r.proficiency,
                              ]
                                .filter(Boolean)
                                .join(" · "),
                            )
                            .filter(Boolean)
                            .join(", ") || "Not provided"}
                        </p>
                      </div>
                    ))}
                    <button
                      disabled={busy}
                      onClick={() => {
                        pick(picks.filter((_, j) => j !== i));
                        display(compare.filter((_, j) => j !== i));
                      }}
                    >
                      Remove
                    </button>
                  </div>
                ))}
              </div>
            </div>
          )}
          {people.map((p, i) => (
            <div key={keys[i] || offset + i}>
              {keys[i] && (
                <button
                  className="pick-cv"
                  disabled={
                    busy || (!picks.includes(keys[i]) && picks.length >= 3)
                  }
                  aria-pressed={picks.includes(keys[i])}
                  onClick={() => {
                    display([]);
                    pick(
                      picks.includes(keys[i])
                        ? picks.filter((k) => k !== keys[i])
                        : [...picks, keys[i]],
                    );
                  }}
                >
                  {picks.includes(keys[i]) ? "Shortlisted ✓" : "Shortlist"}
                </button>
              )}
              <details className="candidate">
                <summary>
                  <strong>{p.overview[0].name || "Shared CV"}</strong>
                  <span>{headlineFor(p) || p.experience[0]?.title || ""}</span>
                  <span>
                    {p.skills
                      .map((s) => s.skill)
                      .filter(Boolean)
                      .slice(0, 5)
                      .join(" · ")}
                  </span>
                  <span>
                    {p.languages
                      .map((s) => s.language)
                      .filter(Boolean)
                      .join(", ")}
                  </span>
                </summary>
                <CV profile={p} />
              </details>
            </div>
          ))}
          {offset > 0 && (
            <button disabled={busy} onClick={() => run(offset - 10)}>
              Previous
            </button>
          )}
          {more && (
            <button disabled={busy} onClick={() => run(offset + 10)}>
              Next
            </button>
          )}
        </>
      )}
      {!recruiter && <p role="status">{notice}</p>}
    </details>
  );
}

export default function Editor() {
  const [profile, set] = useState(empty),
    [step, go] = useState(0),
    [preview, show] = useState(false),
    [dirty, mark] = useState(false),
    [note, msg] = useState(""),
    [mode, access] = useState("loading"),
    [busy, lock] = useState(false),
    [rev, version] = useState<string | null>(null);
  const [visibility, visibilitySet] = useState("private"),
    [review, reviewSet] = useState<Data | null>(null),
    [link, linkSet] = useState(""),
    [shared, sharedSet] = useState<Data | null>(null),
    [admin, adminSet] = useState(false),
    [recruiter, recruiterSet] = useState(false);
  const [includeEmail, setEmail] = useState(false),
    [includePhone, setPhone] = useState(false);
  const contacts = { includeEmail, includePhone };
  async function share(target: string) {
    if (
      target !== "private" &&
      target !== "review" &&
      (!review ||
        !confirm(
          target === "link"
            ? "Anyone with this link can read and copy the reviewed CV. Replace previous access?"
            : "Allow all approved employers to read and copy the reviewed CV? Previous links will stop working.",
        ))
    )
      return;
    lock(true);
    msg("");
    try {
      if (target === "review") {
        const a = await requestTalent("review", contacts);
        if (a.revision !== rev) throw Error();
        reviewSet(clean(a.cv));
        return;
      }
      const a = await requestTalent("visibility", {
        revision: rev,
        visibility: target,
        ...contacts,
      });
      if (!a.revision) throw Error();
      version(a.revision);
      visibilitySet(target);
      reviewSet(null);
      setEmail(false);
      setPhone(false);
      linkSet(a.token ? location.origin + "/talent/#cv=" + a.token : "");
      msg(
        target === "private"
          ? "Access revoked. Copies already downloaded cannot be recalled."
          : "Sharing updated.",
      );
    } catch {
      msg(
        "Could not confirm sharing. Save a local draft and reload to check your settings.",
      );
    } finally {
      lock(false);
    }
  }
  const checks = cvChecks(profile, headlineFor(profile));
  const [design, setDesign] = useState("modern");
  const [educationFirst, prioritize] = useState(false);
  const [layout, arrange] = useState<Key[]>(standardOrder);
  const [live, setLive] = useState(false);
  const [fullOpen, setFullOpen] = useState(false);
  const full = useRef<HTMLDialogElement>(null);
  const dragged = useRef(-1);
  function moveSection(from: number, to: number) {
    if (from < 0 || to < 0 || to >= layout.length) return;
    const copy = layout.slice();
    copy.splice(to, 0, ...copy.splice(from, 1));
    arrange(copy);
    prioritize(copy.indexOf("education") < copy.indexOf("experience"));
  }
  const [references, includeRefs] = useState(true);
  function moveEntry(i: number, dir: number) {
    const rows = [...profile[key]];
    [rows[i], rows[i + dir]] = [rows[i + dir], rows[i]];
    change(rows);
  }
  const [key, title] = sections[step];
  const person = profile.overview[0];
  const file = useRef<HTMLInputElement>(null);
  const completed = sections.filter(([k]) =>
    profile[k].some((r) => r[fields[k][0]]?.trim()),
  ).length;
  useEffect(() => {
    let active = true;
    if (location.hash.startsWith("#cv=")) {
      const token = location.hash.slice(4);
      access("shared");
      requestTalent("readLink", { token })
        .then((a) => {
          if (active) sharedSet(clean(a.cv));
        })
        .catch(() => {
          if (active) access("expired");
        });
      return () => {
        active = false;
      };
    }
    fetch("/api/talent", {
      cache: "no-store",
      signal: AbortSignal.timeout(9000),
    })
      .then(async (res) => {
        if (!res.ok) throw Error();
        const a = await res.json();
        if (!active) return;
        if (typeof a.signedIn !== "boolean") throw Error();
        if (a.profile) set(clean(a.profile));
        visibilitySet(a.visibility || "private");
        adminSet(!!a.admin);
        recruiterSet(!!a.recruiter);
        version(a.revision || null);
        access(!a.signedIn ? "guest" : a.verified ? "account" : "verify");
      })
      .catch(() => {
        if (active) access("file");
      });
    return () => {
      active = false;
    };
  }, []);
  useEffect(() => {
    if (!dirty) return;
    function warn(e: BeforeUnloadEvent) {
      e.preventDefault();
      e.returnValue = true;
    }
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);
  function open(i: number) {
    go(i);
    show(false);
    msg("");
    requestAnimationFrame(() =>
      document.querySelector(".tp-layout")?.scrollIntoView({ block: "start" }),
    );
  }
  function change(rows: Row[]) {
    set({ ...profile, [key]: rows });
    reviewSet(null);
    mark(true);
    msg("");
  }
  function update(i: number, k: string, v: string) {
    const rows = [...profile[key]],
      r = { ...rows[i], [k]: v };
    if (
      key === "education" &&
      (k === "country" || (k === "level" && isSchool(r) !== isSchool(rows[i])))
    )
      delete r.institution;
    if (k === "status" && ["Current", "In progress"].includes(v)) delete r.end;
    rows[i] = r;
    change(rows);
  }
  function issue() {
    for (const [idx, [k, label]] of sections.entries()) {
      for (const r of profile[k]) {
        if (
          !r[fields[k][0]]?.trim() ||
          (k === "education" &&
            (!r.country ||
              !r.institution?.trim() ||
              (localCollege(r) && !hli.includes(r.institution)))) ||
          (k === "experience" && !r.company?.trim())
        ) {
          open(idx);
          msg(
            "Complete the required fields in " +
              label +
              " or remove the empty entry.",
          );
          return true;
        }
        if (r.end && r.start && +r.end < +r.start) {
          open(idx);
          msg("End year must be on or after the start year.");
          return true;
        }
      }
    }
    return false;
  }
  function download() {
    const url = URL.createObjectURL(
      new Blob([JSON.stringify(profile, null, 2)], {
        type: "application/json",
      }),
    );
    const a = document.createElement("a");
    a.href = url;
    a.download = "JobEntra-profile.json";
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 5000);
    if (mode !== "account") mark(false);
    msg(
      "Profile file prepared. Keep it private and use Open file to edit it later.",
    );
  }
  async function save(remove = false) {
    if (remove) {
      if (
        !confirm(
          "Delete your saved talent profile and this draft? Your account and job alerts will stay active.",
        )
      )
        return;
    } else if (issue()) return;
    lock(true);
    msg("");
    try {
      const res = await fetch("/api/talent", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          action: remove ? "delete" : "save",
          revision: rev,
          profile: remove ? undefined : profile,
        }),
      });
      if (res.status === 409) {
        msg(
          "This profile changed in another tab. Download your draft before reloading.",
        );
        return;
      }
      if (!res.ok) throw Error();
      const data = await res.json();
      if (!Object.hasOwn(data, "revision")) throw Error();
      version(data.revision);
      reviewSet(null);
      setEmail(false);
      setPhone(false);
      visibilitySet("private");
      linkSet("");
      mark(false);
      if (remove) {
        set(empty());
        open(0);
      }
      msg(remove ? "Profile deleted." : "Saved privately to your account.");
    } catch {
      msg(
        "Account changes were not confirmed. Download your draft before reloading.",
      );
    } finally {
      lock(false);
    }
  }
  function field(r: Row, i: number, k: string) {
    if (k === "end" && ["In progress", "Current"].includes(r.status))
      return null;
    const institution = k === "institution",
      school = isSchool(r),
      rw = r.country === "Rwanda",
      long = k === "summary" || k === "description";
    const opts =
      institution && rw && !school
        ? hli
        : k === "status"
          ? key === "education"
            ? ["Completed", "In progress", "Incomplete"]
            : ["Current", "Previous"]
          : options[k];
    const query = (r[k] || "").trim().toLowerCase().split(/\s+/);
    const choices =
      institution && rw && school
        ? schools
            .filter((name) =>
              query.every((word) => name.toLowerCase().includes(word)),
            )
            .slice(0, 80)
        : suggestions[k];
    const label =
      k === "email" && key === "references"
        ? "Email"
        : k === "description" && key === "awards"
          ? "Award description"
          : k === "description" && key === "volunteering"
            ? "Achievements"
            : k === "name" && key !== "overview"
              ? key === "projects"
                ? "Project name"
                : "Certificate name"
              : institution
                ? rw
                  ? school
                    ? "School"
                    : "Higher learning institution"
                  : "Institution name"
                : k === "description" && key === "projects"
                  ? "Project description"
                  : labels[k];
    const id = key + i + k,
      required =
        k === fields[key][0] ||
        ["institution", "country", "company"].includes(k);
    const props = {
      id,
      required,
      value: r[k] || "",
      disabled: institution && (!r.level || !r.country),
      onChange: (
        e: React.ChangeEvent<
          HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement
        >,
      ) => update(i, k, e.target.value),
    };
    return (
      <div
        className={long || institution || k === "portfolio" ? "wide" : ""}
        key={k}
      >
        <label htmlFor={id}>
          {label}
          {required ? " *" : ""}
        </label>
        {opts ? (
          <select {...props}>
            <option value="">Select {label.toLowerCase()}</option>
            {opts.map((v) => (
              <option key={v}>{v}</option>
            ))}
          </select>
        ) : long ? (
          <textarea
            {...props}
            rows={4}
            maxLength={1500}
            placeholder={
              k === "summary"
                ? "Summarise your strengths and achievements"
                : "Describe the highlights"
            }
          />
        ) : (
          <input
            {...props}
            type={
              k === "published"
                ? "date"
                : k === "email"
                  ? "email"
                  : k === "phone"
                    ? "tel"
                    : "text"
            }
            maxLength={200}
            list={choices ? id + "-options" : undefined}
            placeholder={
              choices
                ? "Choose or type your own"
                : institution
                  ? "Enter the institution’s full name"
                  : k === "headline"
                    ? "e.g. Finance officer"
                    : k === "name" && key === "overview"
                      ? "Your name"
                      : ""
            }
          />
        )}
        {choices && (
          <datalist id={id + "-options"}>
            {choices.map((v) => (
              <option key={v} value={v} />
            ))}
          </datalist>
        )}
        {institution && rw && (
          <small>
            {school
              ? "Search by school name or district across Rwanda. If your school is missing, enter its name."
              : "Choose from the 2025 list of 36 institutions operating in Rwanda."}
          </small>
        )}
      </div>
    );
  }
  if (mode === "shared" || mode === "expired")
    return (
      <div className="tp">
        <main className="public-cv">
          {shared ? (
            <div className="paper">
              <button onClick={() => window.print()}>Print / Save PDF</button>
              <CV profile={shared} />
            </div>
          ) : (
            <p>
              {mode === "expired"
                ? "This CV link is unavailable or has been revoked."
                : "Opening CV…"}
            </p>
          )}
        </main>
      </div>
    );
  const noun = [
    "",
    "education entry",
    "position",
    "skill",
    "language",
    "certificate",
    "project",
    "award",
    "publication",
    "membership",
    "volunteer role",
    "reference",
  ][step];
  const add = () => {
    change([...profile[key], key === "education" ? { country: "Rwanda" } : {}]);
    requestAnimationFrame(() =>
      document
        .getElementById(key + profile[key].length + fields[key][0])
        ?.focus(),
    );
  };
  return (
    <div className="tp">
      <div className="tp-head">
        <div>
          <a href="/">
            <img src="/jobentra-dark.svg" alt="JobEntra home" width="152" />
          </a>
          <a href="/">Find jobs</a>
          <a aria-current="page" href="/talent/">
            Talent profile
          </a>
          <a href="/alerts">Job alerts</a>
        </div>
      </div>
      <main>
        <div className="tp-hero">
          <small>
            <ShieldCheck /> CV builder
          </small>
          <h1>Talent profile</h1>
          <p>
            Build a CV, choose a design and save a PDF for free. No account
            needed to browse jobs. Authorized administrators can review all
            profiles saved online.
          </p>
        </div>
        {mode === "loading" ? (
          <p role="status">Checking account…</p>
        ) : (
          <>
            <div className="tp-tools">
              <div>
                {mode === "account" ? (
                  <strong>
                    {dirty
                      ? "Unsaved changes"
                      : rev
                        ? "Saved to your account"
                        : "New private profile"}
                  </strong>
                ) : (
                  <>
                    <strong>Private draft</strong> Save a file before leaving.{" "}
                    {mode === "guest" ? (
                      <a href="/alerts?next=talent&mode=login">
                        Sign in to save online
                      </a>
                    ) : mode === "verify" ? (
                      <a href="/alerts">Verify your email</a>
                    ) : (
                      "Account saving unavailable."
                    )}
                  </>
                )}
              </div>
              <input
                hidden
                type="file"
                ref={file}
                accept=".json"
                onChange={async (e) => {
                  const f = e.target.files?.[0];
                  e.target.value = "";
                  if (
                    !f ||
                    ((dirty || rev) &&
                      !confirm("Replace the current draft with this file?"))
                  )
                    return;
                  try {
                    if (f.size > 400000) throw Error();
                    set(clean(JSON.parse(await f.text())));
                    open(0);
                    reviewSet(null);
                    setEmail(false);
                    setPhone(false);
                    mark(true);
                    msg("File opened. Review before saving.");
                  } catch {
                    msg("Choose a valid JobEntra profile JSON file.");
                  }
                }}
              />
              <button disabled={busy} onClick={() => file.current?.click()}>
                <Upload />
                Open file
              </button>
              <button disabled={busy} onClick={download}>
                <Download />
                Save file
              </button>
              {mode === "account" && (
                <button
                  className="primary"
                  disabled={busy}
                  onClick={() => save()}
                >
                  {busy ? "Working…" : "Save profile"}
                </button>
              )}
            </div>
            {(mode === "guest" || mode === "file") && (
              <Draft
                profile={profile}
                restore={(data) => {
                  const draft = clean(data as Data);
                  if (
                    dirty &&
                    !confirm("Replace your edits with the draft from this tab?")
                  )
                    throw Error();
                  set(draft);
                  mark(true);
                  open(0);
                }}
              />
            )}
            {note && (
              <p role="status" className="tp-notice">
                {note}
              </p>
            )}
            {mode === "account" && (
              <>
                <div className="sharing">
                  <strong>
                    Visibility ·{" "}
                    {visibility === "private"
                      ? "Private"
                      : visibility === "link"
                        ? "Anyone with the link"
                        : "Open to approved employers"}
                  </strong>{" "}
                  {visibility !== "private" && (
                    <button disabled={busy} onClick={() => share("private")}>
                      Make private & revoke access
                    </button>
                  )}
                  {link && (
                    <p>
                      Copy this link now. Creating another replaces it.
                      <input
                        aria-label="CV link"
                        readOnly
                        value={link}
                        onFocus={(e) => e.target.select()}
                      />
                      <button
                        onClick={() =>
                          navigator.clipboard.writeText(link).then(
                            () => msg("Link copied."),
                            () => msg("Select the link and copy it manually."),
                          )
                        }
                      >
                        Copy link
                      </button>
                    </p>
                  )}
                  <p>
                    Sharing uses your last online save. Saving again makes your
                    profile private and revokes previous access.
                  </p>
                  {!rev || dirty ? (
                    <p>Save your profile online to review sharing options.</p>
                  ) : !review ? (
                    <div className="contact-choice">
                      <p>
                        Choose which contact details to include in the shared
                        CV. Anyone with access can copy them.
                      </p>
                      {person.email?.trim() && (
                        <label>
                          <input
                            type="checkbox"
                            checked={includeEmail}
                            disabled={busy}
                            onChange={(e) => setEmail(e.target.checked)}
                          />{" "}
                          Include CV email
                        </label>
                      )}
                      {person.phone?.trim() && (
                        <label>
                          <input
                            type="checkbox"
                            checked={includePhone}
                            disabled={busy}
                            onChange={(e) => setPhone(e.target.checked)}
                          />{" "}
                          Include phone number
                        </label>
                      )}
                      {!person.email?.trim() && !person.phone?.trim() && (
                        <p>
                          Add a CV email or phone number in Overview to offer a
                          contact method.
                        </p>
                      )}
                      <button disabled={busy} onClick={() => share("review")}>
                        Review CV for sharing
                      </button>
                    </div>
                  ) : (
                    <>
                      <p>
                        Check the contact details below before sharing. Address,
                        references and link fields are excluded. Remove any
                        private details you typed elsewhere before sharing.
                      </p>
                      <CV profile={review} />
                      <button
                        disabled={busy}
                        onClick={() => share("employers")}
                      >
                        Open to approved employers
                      </button>{" "}
                      <button disabled={busy} onClick={() => share("link")}>
                        {visibility === "link"
                          ? "Replace link"
                          : "Create share link"}
                      </button>{" "}
                      <button onClick={() => reviewSet(null)}>Cancel</button>
                    </>
                  )}
                </div>
                {(admin || recruiter) && (
                  <Directory admin={admin} recruiter={recruiter} />
                )}
              </>
            )}
            <details className="cv-checks">
              <summary>
                CV check{" "}
                <span>
                  {checks.count} of {checks.total} basics
                </span>{" "}
                · {checks.hints.length ? "See suggestions" : "Ready for review"}
              </summary>
              <p>
                These suggestions are optional. Add only the sections that fit
                your background.
              </p>
              {checks.hints.map((h) => (
                <button key={h.label} onClick={() => open(h.step)}>
                  {h.label} →
                </button>
              ))}
            </details>
            <div className="preview-tools">
              {!preview && (
                <button aria-pressed={live} onClick={() => setLive(!live)}>
                  {live ? "Hide live preview" : "Live preview"}
                </button>
              )}
              <button
                onClick={() => {
                  setFullOpen(true);
                  full.current?.showModal();
                }}
              >
                Full-screen CV
              </button>
              <span role="status">
                {dirty
                  ? "Unsaved edits"
                  : rev
                    ? "Saved profile"
                    : "Local draft"}
              </span>
            </div>
            <dialog
              className={"cv-full " + design}
              ref={full}
              onClose={() => setFullOpen(false)}
              aria-label="Full-screen CV"
            >
              <button onClick={() => full.current?.close()}>
                Close preview
              </button>
              {fullOpen && (
                <CV
                  profile={profile}
                  customOrder={layout}
                  references={references}
                />
              )}
            </dialog>
            <div
              className={"tp-layout" + (live && !preview ? " split-edit" : "")}
            >
              <aside>
                <div className="progress">
                  <strong>
                    {Math.round((100 * checks.count) / checks.total)}% of CV
                    basics complete
                  </strong>
                  <progress
                    aria-label="CV basics"
                    max={checks.total}
                    value={checks.count}
                  />
                  <span>{completed} sections started</span>
                </div>
                <select
                  aria-label="Go to CV section"
                  className="cv-jump"
                  value={step}
                  onChange={(e) => open(Number(e.target.value))}
                >
                  {sections.map(([id, label], i) => (
                    <option key={id} value={i}>
                      {i + 1}. {label}
                    </option>
                  ))}
                </select>
                <nav aria-label="Profile sections">
                  {sections.map(([k, label, Icon], idx) => (
                    <button
                      key={k}
                      disabled={busy}
                      aria-current={
                        !preview && step === idx ? "step" : undefined
                      }
                      onClick={() => open(idx)}
                    >
                      <Icon />
                      {label}
                      {profile[k].some((r) => r[fields[k][0]]?.trim()) && (
                        <Check />
                      )}
                    </button>
                  ))}
                </nav>
                <button
                  className="preview"
                  onClick={() => {
                    show(!preview);
                    msg("");
                  }}
                >
                  <Printer />
                  {preview ? "Back to editor" : "Preview CV"}
                </button>
              </aside>
              {preview ? (
                <div className={"paper " + design}>
                  <select
                    className="cv-theme"
                    aria-label="CV design"
                    value={design}
                    onChange={(e) => setDesign(e.target.value)}
                  >
                    <option value="modern">Modern · Teal</option>
                    <option value="classic">Classic · Black</option>
                    <option value="concise">Compact · Navy</option>
                  </select>
                  <button className="primary" onClick={() => window.print()}>
                    <Printer />
                    Print / Save PDF
                  </button>
                  {(!headlineFor(profile) ||
                    !(person.email?.trim() || person.phone?.trim())) && (
                    <button onClick={() => open(0)}>
                      Add{" "}
                      {[
                        !headlineFor(profile) && "headline",
                        !(person.email?.trim() || person.phone?.trim()) &&
                          "email or phone",
                      ]
                        .filter(Boolean)
                        .join(" and ")}{" "}
                      in Overview
                    </button>
                  )}
                  <div className="cv-options">
                    <label>
                      Section order
                      <select
                        value={educationFirst ? "education" : "experience"}
                        onChange={(e) => {
                          const first = e.target.value === "education";
                          prioritize(first);
                          arrange([
                            first ? "education" : "experience",
                            first ? "experience" : "education",
                            ...layout.filter(
                              (k) => k !== "education" && k !== "experience",
                            ),
                          ]);
                        }}
                      >
                        <option value="experience">Experience first</option>
                        <option value="education">Education first</option>
                      </select>
                    </label>
                    {profile.references.some((r) =>
                      r[fields.references[0]]?.trim(),
                    ) && (
                      <label>
                        <input
                          type="checkbox"
                          checked={references}
                          onChange={(e) => includeRefs(e.target.checked)}
                        />{" "}
                        Include references
                      </label>
                    )}
                    <span>
                      These settings apply to this preview and PDF only.
                    </span>
                  </div>
                  <details className="section-sort">
                    <summary>Arrange CV sections</summary>
                    <p>
                      Drag a section or use the arrows. Empty sections stay
                      hidden on your CV.
                    </p>
                    {layout.map((id, i) => (
                      <div
                        key={id}
                        draggable
                        onDragStart={() => (dragged.current = i)}
                        onDragEnd={() => (dragged.current = -1)}
                        onDragOver={(e) => e.preventDefault()}
                        onDrop={(e) => {
                          e.preventDefault();
                          moveSection(dragged.current, i);
                          dragged.current = -1;
                        }}
                      >
                        <span>{sections.find(([k]) => k === id)?.[1]}</span>
                        <button
                          aria-label={"Move " + id + " up"}
                          disabled={!i}
                          onClick={() => moveSection(i, i - 1)}
                        >
                          ↑
                        </button>
                        <button
                          aria-label={"Move " + id + " down"}
                          disabled={i === layout.length - 1}
                          onClick={() => moveSection(i, i + 1)}
                        >
                          ↓
                        </button>
                      </div>
                    ))}
                  </details>
                  <CV
                    customOrder={layout}
                    profile={profile}
                    educationFirst={educationFirst}
                    references={references}
                  />
                </div>
              ) : (
                <div className="sheet">
                  <small>
                    SECTION {step + 1} / {sections.length}
                  </small>
                  <h2>{title}</h2>
                  <p>
                    {
                      [
                        "Introduce yourself and choose how you’d like to work.",
                        "Add each qualification separately, starting with your most recent.",
                        "Include jobs and internships.",
                        "Choose a skill or type your own, then select your proficiency.",
                        "Add the languages you use at work.",
                        "List your professional credentials.",
                        "Highlight work you’re proud of.",
                        "Include the awarding organization and what the award recognized.",
                        "List authors in publication order and include a DOI or link if available.",
                        "Include your membership level and dates.",
                        "Describe your responsibilities and the impact of your work.",
                        "Ask permission before including someone\u2019s contact details in your CV.",
                      ][step]
                    }
                  </p>
                  <fieldset disabled={busy}>
                    <legend>
                      Fields marked * are required for each entry.
                    </legend>
                    {profile[key].map((r, i) => (
                      <div className="entry" key={i}>
                        {step !== 0 && (
                          <div className="entry-top">
                            <strong>
                              {title} · {i + 1}
                            </strong>
                            {profile[key].length > 1 && (
                              <div className="move-entry">
                                <button
                                  disabled={!i}
                                  onClick={() => moveEntry(i, -1)}
                                  aria-label={"Move entry " + (i + 1) + " up"}
                                >
                                  ↑ Up
                                </button>
                                <button
                                  disabled={i === profile[key].length - 1}
                                  onClick={() => moveEntry(i, 1)}
                                  aria-label={"Move entry " + (i + 1) + " down"}
                                >
                                  ↓ Down
                                </button>
                              </div>
                            )}
                            <button
                              type="button"
                              onClick={() => {
                                if (
                                  !Object.values(r).some(Boolean) ||
                                  confirm("Remove this entry?")
                                )
                                  change(
                                    profile[key].filter((_, j) => j !== i),
                                  );
                              }}
                            >
                              <Trash2 /> Remove
                            </button>
                          </div>
                        )}
                        <div className="fields">
                          {fields[key].map((k) => field(r, i, k))}
                        </div>
                      </div>
                    ))}
                    {step !== 0 && profile[key].length < 40 && (
                      <button className="add" onClick={add}>
                        <Plus />
                        Add {noun}
                      </button>
                    )}
                  </fieldset>
                  <div className="stepper">
                    {step > 0 && (
                      <button onClick={() => open(step - 1)}>
                        <ChevronLeft />
                        Back
                      </button>
                    )}
                    <button
                      className="primary"
                      onClick={() =>
                        step === sections.length - 1
                          ? show(true)
                          : open(step + 1)
                      }
                    >
                      {sections[step + 1]?.[1] || "Preview CV"} <ArrowRight />
                    </button>
                  </div>
                </div>
              )}
              {live && !preview && (
                <div className={"paper live-paper " + design}>
                  <CV
                    profile={profile}
                    customOrder={layout}
                    references={references}
                  />
                </div>
              )}
            </div>
            <div className="tp-bottom">
              Authorized JobEntra administrators can view all online profiles,
              including private profiles, contact details and references. Keep
              downloaded files private.{" "}
              {rev && (
                <button disabled={busy} onClick={() => save(true)}>
                  Delete profile
                </button>
              )}
            </div>
          </>
        )}
      </main>
    </div>
  );
}
