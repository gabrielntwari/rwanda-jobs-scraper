import { connect } from "cloudflare:sockets";

async function smtp(key, address, code, reset, probe, jobs, stop) {
  const socket = connect(
    { hostname: "smtp.gmail.com", port: 465 },
    { secureTransport: "on" },
  );
  const timer = setTimeout(() => socket.close().catch(() => {}), 9000);
  try {
    const reader = socket.readable.getReader();
    const writer = socket.writable.getWriter();
    const decoder = new TextDecoder();
    let buffer = "";
    async function command(line, expected) {
      if (line) await writer.write(new TextEncoder().encode(line + "\r\n"));
      while (true) {
        while (!buffer.includes("\r\n")) {
          const { done, value } = await reader.read();
          if (done) throw Error("SMTP disconnected");
          buffer += decoder.decode(value, { stream: true });
        }
        const end = buffer.indexOf("\r\n");
        const response = buffer.slice(0, end);
        buffer = buffer.slice(end + 2);
        if (!response.startsWith(String(expected)))
          throw Error("SMTP rejected");
        if (response[3] === " ") return;
      }
    }
    const sender = "rwandajobsalerts@gmail.com";
    await command(null, 220);
    await command("EHLO rwandajobs.pages.dev", 250);
    await command("AUTH PLAIN " + btoa("\0" + sender + "\0" + key), 235);
    if (probe) return;
    await command("MAIL FROM:<" + sender + ">", 250);
    await command("RCPT TO:<" + address + ">", 250);
    await command("DATA", 354);
    if (jobs) {
      const body =
        jobs.join("\n\n") +
        "\n\nAll matches and preferences\nhttps://jobentra.pages.dev/alerts#matches\n\nUnsubscribe\nhttps://jobentra.pages.dev/alerts?unsubscribe=" +
        stop;
      let binary = "";
      for (const byte of new TextEncoder().encode(
        body.replace(/\r?\n/g, "\r\n"),
      ))
        binary += String.fromCharCode(byte);
      await command(
        [
          "From: JobEntra <" + sender + ">",
          "To: " + address,
          "Subject: JobEntra - " +
            jobs.length +
            " new match" +
            (jobs.length === 1 ? "" : "es"),
          "MIME-Version: 1.0",
          "Content-Type: text/plain; charset=UTF-8",
          "Content-Transfer-Encoding: base64",
          "",
          ...btoa(binary).match(/.{1,76}/g),
          ".",
        ].join("\r\n"),
        250,
      );
      return;
    }
    await command(
      [
        "From: JobEntra <" + sender + ">",
        "To: " + address,
        "Subject: Your JobEntra confirmation code",
        "",
        "Use " +
          code +
          " to " +
          (reset ? "reset your password" : "verify your email") +
          " on JobEntra.",
        "It expires in 15 minutes. Never share this code.",
        "If you did not request this, ignore this email.",
        ".",
      ].join("\r\n"),
      250,
    );
  } finally {
    clearTimeout(timer);
    socket.close().catch(() => {});
  }
}

async function accountMail(request, env) {
  const key = env.MAIL_APP_PASSWORD?.replace(/\s/g, "");
  const reply = (status) => new Response(null, { status, headers: noStore });
  if (!key || request.method !== "POST") return reply(404);
  const signature = request.headers.get("x-rj-signature") || "";
  if (!/^[a-f0-9]{64}$/.test(signature)) return reply(403);
  const text = await request.text();
  if (text.length > 200000) return reply(400);
  const enc = new TextEncoder();
  const derived = await crypto.subtle.digest(
    "SHA-256",
    enc.encode("rj-mail-v1:" + key),
  );
  const hmac = await crypto.subtle.importKey(
    "raw",
    derived,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["verify"],
  );
  const bytes = Uint8Array.from(signature.match(/../g), (s) => parseInt(s, 16));
  if (!(await crypto.subtle.verify("HMAC", hmac, bytes, enc.encode(text))))
    return reply(403);
  const { time, address, code, reset, probe, jobs, stop } = JSON.parse(text);
  if (!Number.isFinite(time) || Math.abs(Date.now() - time) > 30000)
    return reply(403);
  if (
    !probe &&
    (!/^[-a-z0-9._%+]+@[a-z0-9.-]+\.[a-z]{2,63}$/.test(address) ||
      (jobs
        ? !Array.isArray(jobs) ||
          !jobs.length ||
          jobs.length > 50 ||
          !jobs.every((x) => typeof x === "string") ||
          !/^[A-Za-z0-9_-]{43}$/.test(stop)
        : !/^[A-F0-9]{10}$/.test(code)))
  )
    return reply(400);
  try {
    await smtp(key, address, code, reset, probe, jobs, stop);
    return reply(204);
  } catch {
    return reply(503);
  }
}
// Filled by the private backend deployment after its readiness check.
const accounts =
  "https://ecotfgnfglxnyoerwobm.supabase.co/functions/v1/rwanda-accounts";
const feeds =
  "https://raw.githubusercontent.com/gabrielntwari/rwanda-jobs-scraper/public-feeds/feeds/";
async function approvedJobs(directory = false) {
  try {
    const response = await fetch(accounts + "?approved", {
      redirect: "manual", signal: AbortSignal.timeout(3500),
      ...(directory ? {cf:{cacheEverything:true,cacheTtlByStatus:{"200":30,"400-599":0}}} : {}),
    });
    if (response.ok && response.headers.get("content-type")?.includes("application/json")) {
      const {approved} = await response.json();
      if (Array.isArray(approved)) return approved;
    }
  } catch {}
  return null;
}

function combineJobs(feed, approved) {
  const source = "Employer submission";
  const key = r => JSON.stringify([r.source_url,r.company,r.title]);
  const previous = new Map(feed.rows.filter(r=>r.source===source).map(r=>[key(r),r]));
  const rows = feed.rows.filter(r=>r.source!==source);
  const seen = new Set(rows.map(key));
  for (const job of approved || []) {
    const {title,company,district,source_url,deadline,added} = job;
    const id = key(job);
    if (!title || !company || !/^https:\/\//i.test(source_url) ||
        !(Date.parse(deadline)>Date.now()) || seen.has(id)) continue;
    seen.add(id);
    const old = previous.get(id);
    rows.push({title,company,district,source_url,deadline,added,listed:added,source,
      category:"Employment",industry:old?.industry||"",job_function:old?.job_function||"",
      experience:"",skills_text:"",education:"",pay:"",deadline_conflict:false,posted:null,archive_at:null});
  }
  return {...feed, rows, employerFeedUnavailable:approved===null};
}
const noStore = {
  "Cache-Control": "private, no-store",
  "Referrer-Policy": "same-origin",
};

// The hosted account service returns one shared template. Split it before
// sending HTML so hidden account data isn't shipped to the other view.
function accountView(html, employer) {
  if (!html.includes('class="banner"') || !html.includes('<section>')) return html;
  const vacancy = /<details id="employers"[^>]*>[\s\S]*?<\/details>/;
  const review = /<details id="reviews"[^>]*>[\s\S]*?<\/details>/;
  if (!employer) {
    return html.replace(vacancy, "").replace(review, "")
      .replace('</header>', '</header><nav class="account-links"><a href="/employers/">Employer dashboard →</a> <a href="/vacancies">Submit a vacancy →</a></nav>');
  }
  html = html.replace(/<title>[^<]*<\/title>/, "<title>Submit a vacancy · JobEntra</title>")
    .replace(/<div class="banner">[\s\S]*?<\/div>/,
      '<div class="banner"><small>JOBENTRA / EMPLOYERS</small><h1>Submit a vacancy</h1><p>Provide the official application link and deadline. We review each vacancy before publication.</p></div>')
    .replaceAll('href="/alerts?mode=login"', 'href="/vacancies?mode=login"')
    .replaceAll('href="/alerts"', 'href="/vacancies"')
    .replace("Create your account", "Register to post a vacancy")
    .replace("Welcome back", "Employer sign in")
    .replace("Save your preferred roles, locations and sectors in one place.", "Already have a JobEntra account? Sign in to submit and track vacancies.")
    .replace("to save preferences.", "to submit a vacancy.")
    .replace("We use your email for your account and alerts you choose.", "Your account email stays private.")
    .replace('</header>', '</header><nav class="account-links"><a href="/employers/">Employer dashboard →</a> <a href="/alerts">My job alerts →</a></nav>');
  if (!html.includes('value="logout"')) return html;
  const end = html.indexOf("</form></div>", html.indexOf('value="logout"'));
  if (end < 0) return "Please refresh your account page.";
  const prefix = html.slice(0, end + "</form></div>".length)
    .replace(/<p>(Alerts paused|Email alerts enabled)<\/p>/, "<p>Email verified</p>");
  const rest = html.slice(end + "</form></div>".length);
  const form = rest.match(vacancy)?.[0];
  const content = form
    ? form.replace(/<details id="employers"[^>]*>/, '<details id="employers" open>')
        .replace("Employers · Submit a vacancy", "Vacancy details") + (rest.match(review)?.[0] || "")
    : rest.split(/<div class="inbox"|<h2>Job preferences|<\/section>/)[0]
        .replace("Verify this address, then save your preferences to enable alerts.", "Verify your email to submit a vacancy.");
  return prefix + content + "</section></main></body></html>";
}

async function account(request, url) {
  const employer = url.pathname === "/vacancies" ||
    (url.pathname === "/alerts" && (url.searchParams.has("employers") || url.searchParams.has("reviews")));
  if (url.pathname === "/vacancies") url.searchParams.set("employers", "");
  if (!["GET", "POST"].includes(request.method)) {
    return new Response(null, { status: 405 });
  }
  if (
    request.method === "POST" &&
    request.headers.get("Origin") !== url.origin
  ) {
    return new Response("Invalid origin", { status: 403, headers: noStore });
  }
  const headers = new Headers();
  for (const name of ["content-type"]) {
    if (request.headers.has(name)) headers.set(name, request.headers.get(name));
  }
  const cookies = (request.headers.get("cookie") || "")
    .split(/; */)
    .filter((c) => /^__Host-rj-(form|session)=[A-Za-z0-9_-]{43}$/.test(c));
  headers.set("x-rj-cookies", cookies.join("; "));
  const res = await fetch(accounts + url.search, {
    method: request.method,
    headers,
    body: request.body,
    redirect: "manual",
  });
  if (url.search === "?talent" && res.status === 404) return new Response(null, { status: 404, headers: noStore });
  if (![200, 400, 403, 409, 429, 503].includes(res.status)) {
    return new Response("Account service unavailable", {
      status: 503,
      headers: noStore,
    });
  }
  if (url.search === "?talent" || url.search === "?planner" || url.search.startsWith("?report=")) {
    if (!res.headers.get("content-type")?.includes("application/json"))
      return new Response(null, {
        status: res.ok ? 503 : res.status,
        headers: noStore,
      });
    return new Response(res.body, {
      status: res.status,
      headers: {
        ...noStore,
        "Content-Type": "application/json",
        "X-Content-Type-Options": "nosniff",
      },
    });
  }
  const out = new Headers({
    ...noStore,
    "Content-Type": "text/html; charset=utf-8",
    "X-Robots-Tag": "noindex, nofollow",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy":
      "default-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
    "X-Content-Type-Options": "nosniff",
  });
  const redirect = res.headers.get("x-rj-redirect") === "1";
  if (redirect) {
    out.set(
      "Location",
      url.searchParams.get("next") === "talent" && res.headers.get("x-rj-session") !== "clear"
        ? "/talent/"
        : url.searchParams.get("next") === "rating" &&
        /^[A-Za-z0-9_-]{43}$/.test(res.headers.get("x-rj-session") || "")
        ? "/#rating"
        : res.headers.get("x-saved") === "1"
          ? "/alerts?saved=1"
          : employer
            ? url.searchParams.has("reviews") ? "/vacancies?reviews#reviews" : "/vacancies"
            : "/alerts",
    );
  }
  for (const key of ["form", "session"]) {
    const value = res.headers.get("x-rj-" + key);
    const clear = value === "clear" && key === "session";
    if (!clear && !/^[A-Za-z0-9_-]{43}$/.test(value || "")) continue;
    const age =
      key === "form" ? "" : clear ? "; Max-Age=0" : "; Max-Age=2592000";
    out.append(
      "Set-Cookie",
      "__Host-rj-" +
        key +
        "=" +
        (clear ? "" : value) +
        "; Path=/; Secure; HttpOnly; SameSite=Lax" +
        age,
    );
  }
  // Keep the hosted account forms consistent during the branding rollout.
  let body = redirect ? null : res.body;
  if (body) {
    body = (await res.text())
      .replace("Rwanda<span>Jobs</span>", '<img src="/jobentra-dark.svg" alt="JobEntra" width="152" height="32">')
      .replace("RWANDAJOBS &nbsp;", "JOBENTRA &nbsp;")
      .replace('<a href="/">RwandaJobs</a>', '<a href="/">JobEntra</a>')
      .replaceAll(" · RwandaJobs</title>", " · JobEntra</title>")
      .replaceAll("RwandaJobs checks each submission", "JobEntra checks each submission")
      .replaceAll("registered with RwandaJobs.", "registered with JobEntra.")
      .replaceAll("New to RwandaJobs?", "New to JobEntra?")
      .replaceAll("your RwandaJobs email", "your JobEntra email");
  }
  if (body && (url.pathname === "/alerts" || url.pathname === "/vacancies")) body = accountView(body, employer);
  if (body && url.pathname === "/alerts" && url.searchParams.get("next") === "talent") {
    body = body.replaceAll('href="/alerts?mode=login"', 'href="/alerts?mode=login&amp;next=talent"')
      .replaceAll('href="/alerts"', 'href="/alerts?next=talent"')
      .replace("Find your job matches", "Your talent profile")
      .replaceAll("Save your preferences to see matching jobs here.", "Sign in or register to save your private profile.")
      .replace("Save your preferred roles, locations and sectors in one place.", "Use one JobEntra account for your profile and optional alerts.")
      .replace("JOB ALERTS", "TALENT PROFILE");
  }
  return new Response(body, {
    status: redirect ? 303 : res.status,
    headers: out,
  });
}

async function rating(request, url, env = {}) {
  const reject = (status) => new Response(null, { status, headers: noStore });
  const post = request.method === "POST";
  if (!post && request.method !== "GET") return reject(405);
  const headers = new Headers();
  const cookies = (request.headers.get("cookie") || "").split(/; */);
  const session = cookies.find((c) =>
    /^__Host-rj-session=[A-Za-z0-9_-]{43}$/.test(c),
  );
  const guest = cookies.find((c) =>
    /^__Host-rj-guest=[A-Za-z0-9_-]{43}$/.test(c),
  );
  let device = guest;
  if (post && !device)
    device =
      "__Host-rj-guest=" +
      btoa(String.fromCharCode(...crypto.getRandomValues(new Uint8Array(32))))
        .replaceAll("+", "-")
        .replaceAll("/", "_")
        .slice(0, 43);
  const identity = [session, device].filter(Boolean).join("; ");
  headers.set("x-rj-cookies", identity);
  if (post) {
    if (request.headers.get("Origin") !== url.origin) return reject(403);
    const stars = request.headers.get("x-rj-stars") || "";
    const note = request.headers.get("x-rj-note") || "";
    if (!/^[1-5]$/.test(stars) || note.length > 6500) return reject(400);
    if (env.TURNSTILE_SECRET_KEY || env.TURNSTILE_SITE_KEY) {
      if (!env.TURNSTILE_SECRET_KEY || !env.TURNSTILE_SITE_KEY)
        return reject(503);
      const token = request.headers.get("x-rj-challenge");
      if (!token || token.length > 2048) return reject(403);
      const check = await fetch(
        "https://challenges.cloudflare.com/turnstile/v0/siteverify",
        {
          method: "POST",
          body: new URLSearchParams({
            secret: env.TURNSTILE_SECRET_KEY,
            response: token,
          }),
        },
      );
      const result = await check.json();
      if (
        !result.success ||
        result.hostname !== url.hostname ||
        result.action !== "rating"
      )
        return reject(403);
    }
    if (!env.MAIL_APP_PASSWORD) return reject(503);
    const time = String(Date.now()),
      enc = new TextEncoder();
    const derived = await crypto.subtle.digest(
      "SHA-256",
      enc.encode("rj-mail-v1:" + env.MAIL_APP_PASSWORD.replace(/\s/g, "")),
    );
    const key = await crypto.subtle.importKey(
      "raw",
      derived,
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"],
    );
    const sign = async (text) =>
      Array.from(
        new Uint8Array(await crypto.subtle.sign("HMAC", key, enc.encode(text))),
        (b) => b.toString(16).padStart(2, "0"),
      ).join("");
    const bucket = await sign(
      "rating-limit:" +
        Math.floor(Date.now() / 3600000) +
        ":" +
        request.headers.get("CF-Connecting-IP"),
    );
    headers.set("x-rj-time", time);
    headers.set("x-rj-bucket", bucket);
    headers.set("x-rj-stars", stars);
    headers.set("x-rj-note", note);
    headers.set(
      "x-rj-proof",
      await sign(
        JSON.stringify(["rating", time, bucket, identity, stars, note]),
      ),
    );
  }
  const result = await fetch(accounts + "?rating", {
    method: request.method,
    headers,
    redirect: "manual",
  });
  if (
    !result.ok ||
    !result.headers.get("content-type")?.includes("application/json")
  )
    return reject(
      [400, 403, 429].includes(result.status) ? result.status : 503,
    );
  const { votes, average, mine, note, signedIn } = await result.json();
  const out = new Headers({ ...noStore, "Content-Type": "application/json" });
  if (post && !signedIn && !guest)
    out.set(
      "Set-Cookie",
      device + "; Max-Age=31536000; Path=/; Secure; HttpOnly; SameSite=Lax",
    );
  if (post && signedIn && guest)
    out.set(
      "Set-Cookie",
      "__Host-rj-guest=; Max-Age=0; Path=/; Secure; HttpOnly; SameSite=Lax",
    );
  return new Response(
    JSON.stringify({
      votes,
      average,
      mine,
      note,
      signedIn,
      siteKey: env.TURNSTILE_SITE_KEY || "",
    }),
    { headers: out },
  );
}
const site = "https://jobentra.pages.dev";
const esc = (s) =>
  String(s ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
const slug = (s) =>
  s
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .slice(0, 80)
    .replace(/^-|-$/g, "");
// Preserve existing bookmarks and shared paths when adding MIFOTRA deep links.
function listingIdentity(r) {
  return r.source_url.startsWith("https://recruitment.mifotra.gov.rw/?q=")
    ? "https://recruitment.mifotra.gov.rw"
    : r.source_url;
}
function jobPath(r) {
  let id = 2166136261;
  for (const c of listingIdentity(r)) id = Math.imul(id ^ c.charCodeAt(0), 16777619);
  return "/opportunity/" + slug(r.title) + "-" + (id >>> 0).toString(36) + "/";
}

// Use only matched source postings. Discovery dates are not publication dates.
async function posting(r) {
  if (
    r.category !== "Employment" ||
    !r.company ||
    !r.deadline ||
    r.deadline_conflict ||
    !/^https:\/\/jobnziza\.com\/read_job_post\/[\w-]+$/.test(r.source_url)
  )
    return;
  try {
    const res = await fetch(feeds + "postings.json", { cf: { cacheTtl: 300 } });
    if (!res.ok) return;
    const data = (await res.json())[r.source_url];
    if (!data) return;
    const address = data.jobLocation.address;
    const eq = (a, b) => a.trim().toLowerCase() === b.trim().toLowerCase();
    if (
      data["@type"] !== "JobPosting" ||
      data.url !== r.source_url ||
      !eq(data.title, r.title) ||
      !eq(data.hiringOrganization.name, r.company) ||
      address.addressCountry !== "RW" ||
      !address.addressLocality ||
      !/^\d{4}-\d\d-\d\d$/.test(data.datePosted) ||
      !(Date.parse(data.datePosted) <= Date.now()) ||
      data.validThrough !== r.deadline.slice(0, 10)
    )
      return;
    const description = data.description
      .replaceAll("&amp;", "&")
      .replaceAll("&nbsp;", " ")
      .replaceAll("&#39;", "'")
      .replaceAll("&quot;", '"')
      .trim();
    if (
      description.length < 500 ||
      !/qualifications?|experience|requirements?/i.test(description) ||
      !/apply|application/i.test(description)
    )
      return;
    return {
      "@context": "https://schema.org",
      "@type": "JobPosting",
      title: r.title,
      description: esc(description).replace(/\n/g, "<br>"),
      datePosted: data.datePosted,
      validThrough: r.deadline,
      hiringOrganization: { "@type": "Organization", name: r.company },
      jobLocation: {
        "@type": "Place",
        address: {
          "@type": "PostalAddress",
          addressCountry: "RW",
          addressLocality: address.addressLocality,
        },
      },
    };
  } catch {
    return;
  }
}
async function directory(request) {
  if (!["GET", "HEAD"].includes(request.method))
    return new Response(null, { status: 405 });
  const path = new URL(request.url).pathname;
  let rows;
  try {
    const [feed,approved] = await Promise.all([fetch(feeds + "jobs.json", { cf: { cacheTtl: 300 } }), approvedJobs(true)]);
    if (!feed.ok) throw Error();
    rows = combineJobs(await feed.json(),approved).rows
      .filter(
        (r) =>
          r.title &&
          /^https?:\/\//i.test(r.source_url) &&
          Date.parse(r.deadline || r.archive_at) > Date.now(),
      )
      .sort((a, b) => (a.deadline || "z").localeCompare(b.deadline || "z"));
  } catch {
    return new Response("Listings temporarily unavailable", {
      status: 503,
      headers: { "Retry-After": "300" },
    });
  }
  const root = "/jobs-in-rwanda/";
  const groups = new Map([[root, { name: "Jobs in Rwanda", items: [] }]]);
  const jobs = new Map();
  for (const r of rows) {
    jobs.set(jobPath(r), r);
    const add = (key, name) => {
      if (!groups.has(key)) groups.set(key, { name, items: [] });
      groups.get(key).items.push(r);
    };
    if (r.company && slug(r.company))
      add(
        root + "employer/" + slug(r.company) + "/",
        "Opportunities at " + r.company,
      );
    if (r.category === "Employment") {
      add(root);
      if (r.district)
        add(
          root + "location/" + slug(r.district) + "/",
          "Jobs in " + r.district,
        );
      if (r.industry)
        add(
          root + "industry/" + slug(r.industry) + "/",
          r.industry + " jobs in Rwanda",
        );
    } else if (r.category)
      add(
        root + "type/" + slug(r.category) + "/",
        ({
          Internship: "Internships",
          Consultancy: "Consultancies",
          Tender: "Tenders",
          Scholarship: "Scholarships",
        }[r.category] || r.category) + " in Rwanda",
      );
  }
  const reply = (body, type = "text/html", status = 200) =>
    new Response(request.method === "HEAD" ? null : body, {
      status,
      headers: {
        "Content-Type": type + "; charset=utf-8",
        "Cache-Control": "public, max-age=120",
      },
    });
  if (path === "/sitemap.xml")
    return reply(
      '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">' +
        ["/", ...groups.keys(), ...jobs.keys()]
          .map((p) => "<url><loc>" + site + p + "</loc></url>")
          .join("\n") +
        "</urlset>",
      "application/xml",
    );
  const group = groups.get(path),
    r = jobs.get(path);
  if (!group && !r)
    return reply(
      '<a href="/jobs-in-rwanda/">Browse current jobs in Rwanda</a>',
      "text/html",
      404,
    );
  const canonical = site + path;
  const link = (p, name) => '<a href="' + esc(p) + '">' + esc(name) + "</a>";
  const card = (j) =>
    "<article>" +
    link(jobPath(j), j.title) +
    "<div>" +
    esc(
      [
        j.company,
        j.district,
        j.deadline && "Apply by " + j.deadline.slice(0, 10),
      ]
        .filter(Boolean)
        .join(" · "),
    ) +
    "</div></article>";
  let title, summary, content;
  if (group) {
    title = group.name;
    summary =
      group.items.length +
      " open listings. Compare employers and application deadlines, starting with the earliest closing date.";
    const menu = ["type", "location", "industry", "employer"]
      .map((k) => {
        const entries = [...groups]
          .filter(([p]) => p.startsWith(root + k + "/"))
          .sort((a, b) => b[1].items.length - a[1].items.length);
        return entries.length
          ? "<details><summary>Browse by " +
              k +
              "</summary><nav>" +
              entries
                .map(([p, g]) => link(p, g.name + " (" + g.items.length + ")"))
                .join("") +
              "</nav></details>"
          : "";
      })
      .join("");
    content =
      "<section>" +
      menu +
      "</section><section>" +
      group.items.map(card).join("") +
      "</section>";
  } else {
    title = r.title;
    summary = [r.company, r.district, r.category].filter(Boolean).join(" · ");
    const post = await posting(r);
    const share = encodeURIComponent(canonical);
    const exp = r.experience;
    const applicationHost = URL.canParse(r.source_url) ? new URL(r.source_url).hostname : "";
    content =
      `<nav class="apply" data-job="${esc(JSON.stringify([listingIdentity(r), r.title, r.company]))}">${link(r.source_url, r.source_url.startsWith("https://careers.mtn.co.rw/#:~:text=") ? "Find on MTN ↗" : "View & apply ↗")}<button disabled data-field="saved">Save</button><button disabled data-field="applied">Mark applied</button></nav><div role="status" id="planner-status"></div>` +
      "<section><h2>Listing details</h2>" +
      Object.entries({
        "Listing type": r.category,
        Industry: r.industry,
        Education: r.education,
        "Reported pay": r.pay && r.pay + " · confirm pay period at source",
        "Skills mentioned": r.skills_text,
        "Job function": r.job_function,
        Experience:
          exp &&
          (/^[0-9+–. -]+$/.test(exp)
            ? exp + (exp === "1" ? " year" : " years")
            : exp),
        Posted: post?.datePosted || r.posted,
        Location: post?.jobLocation.address.addressLocality || r.district,
        Deadline: r.deadline
          ? new Date(r.deadline).toLocaleString("en-GB", {
              timeZone: "Africa/Kigali",
            }) + " CAT"
          : "Check with the employer",
        Source: r.source,
        "Application website": applicationHost,
      })
        .filter(([, v]) => v)
        .map(
          ([k, v]) =>
            "<article><strong>" + k + "</strong>" + esc(v) + "</article>",
        )
        .join("") +
      "<nav>" +
      (r.company && slug(r.company)
        ? link(
            root + "employer/" + slug(r.company) + "/",
            "More from " + r.company,
          )
        : "") +
      link("/alerts", "Get job alerts") +
      "</nav></section>" +
      (post
        ? "<section><h2>Job description</h2>" +
          post.description +
          '</section><script type="application/ld+json">' +
          JSON.stringify(post).replaceAll("<", "\\u003c") +
          "</script>"
        : "<section><h2>Application instructions</h2>Open the original listing for full requirements and submission instructions. " +
          link(r.source_url, "Read the original listing ↗") +
          "</section>") +
      "<section>Never pay for recruitment. Confirm dates with the original source. " +
      link(
        "mailto:rwandajobsalerts@gmail.com?subject=Report%20a%20listing&body=" +
          share,
        "Report this listing",
      ) +
      " · " + link("/content-removal/", "Content Removal Policy") +
      "</section>" +
      "<h2>Share this opportunity</h2><nav>" +
      link(
        "https://wa.me/?text=" + encodeURIComponent(title + " ") + share,
        "WhatsApp",
      ) +
      link(
        "https://www.linkedin.com/sharing/share-offsite/?url=" + share,
        "LinkedIn",
      ) +
      link(
        "https://www.facebook.com/sharer/sharer.php?u=" + share,
        "Facebook",
      ) +
      "</nav>";
    const related = rows
      .filter(
        (j) =>
          j !== r &&
          j.category === r.category &&
          ((r.job_function && j.job_function === r.job_function) ||
            (r.industry && j.industry === r.industry) ||
            (r.district && j.district === r.district)),
      )
      .sort(
        (a, b) =>
          Number(!!r.job_function && b.job_function === r.job_function) -
          Number(!!r.job_function && a.job_function === r.job_function),
      )
      .slice(0, 4);
    if (related.length)
      content +=
        "<section><h2>Similar opportunities</h2>" +
        related.map(card).join("") +
        "</section>";
  }
  const label = esc(
    title + (r?.company ? " at " + r.company : "") + " | JobEntra",
  );
  return reply(
    `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${label}</title><link rel="canonical" href="${canonical}"><meta name="description" content="${esc(title + " — " + summary)}"><meta property="og:title" content="${label}"><meta property="og:url" content="${canonical}"><meta property="og:description" content="${esc(summary)}"><meta property="og:image" content="${site}/jobentra-share.png"><link rel="stylesheet" href="/assets/operations.css"><style>main{max-width:940px;overflow-wrap:anywhere}summary{cursor:pointer;padding:8px;color:#006b60;font-weight:650}</style></head><body><script defer src="/assets/listing.js"></script><main><header><a href="/"><img src="/jobentra-light.svg" alt="JobEntra" width="152" height="32"></a><a id="return" href="/">← Back to results</a><a href="/alerts">Job alerts</a></header><div class="hero"><h1>${esc(title)}</h1>${esc(summary)}</div>${content}</main></body></html>`,
  );
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const { pathname } = url;
    // Keep the exact Search Console URL despite Pages HTML redirects.
    if (
      ((url.hostname === "rwandajobs.pages.dev" || url.origin === site) &&
        pathname === "/googlef7c740cf8c73e24f.html") ||
      (url.origin === site && pathname === "/googleec95ba1539df1097.html")
    ) {
      return new Response(
        "google-site-verification: " + pathname.slice(1),
        {
          headers: { "Content-Type": "text/html; charset=utf-8" },
        },
      );
    }
    // Both Pages projects run this worker. Keep APIs, form posts and installed app assets local.
    if (
      url.hostname === "rwandajobs.pages.dev" &&
      ["GET", "HEAD"].includes(request.method) &&
      !pathname.startsWith("/api/") &&
      !pathname.startsWith("/_next/") &&
      !pathname.startsWith("/assets/") &&
      !/\.(js|css|webmanifest|png|svg|ico|woff2?)$/i.test(pathname)
    ) {
      return Response.redirect(site + pathname + url.search, 301);
    }
    if (pathname === "/api/account-mail") return accountMail(request, env);
    if (pathname === "/api/rating") return rating(request, url, env);
    if (
      pathname === "/sitemap.xml" ||
      pathname.startsWith("/jobs-in-rwanda/") ||
      pathname.startsWith("/opportunity/")
    )
      return directory(request);
    if (pathname === "/jobs-in-rwanda")
      return Response.redirect(url.origin + "/jobs-in-rwanda/", 301);
    if (pathname === "/admin") {
      if (request.method !== "GET") return new Response(null, { status: 405 });
      url.search = "?admin";
      return account(request, url);
    }
    if (pathname === "/api/talent") {
      if (request.method === "POST" && request.headers.get("content-type")?.split(";")[0].trim().toLowerCase() !== "application/json") return new Response(null, {status: 415, headers: noStore});
      url.search = "?talent";
      return account(request, url);
    }
    if (pathname === "/api/planner") {
      url.search = "?planner";
      return account(request, url);
    }
    if (pathname === "/alerts" || pathname === "/vacancies") return account(request, url);
    if (!pathname.startsWith("/api/")) return env.ASSETS.fetch(request);
    const route = /^\/api\/(jobs|insights|sources|archive)$/.exec(pathname);
    if (request.method !== "GET" || !route) {
      return new Response("Not found", { status: 404 });
    }
    if (route[1] !== "jobs") {
      url.search = "?report=" + route[1];
      return account(request, url);
    }
    // Keep upstream cache keys bounded and independent of user query strings.
    const minute = Math.floor(Date.now() / 60000);
    const key = new URL(pathname + "?feed=" + minute, url).href;
    const cache = caches.default;
    const hit = url.searchParams.get("refresh") === "1" ? null : await cache.match(key);
    if (hit) return hit;
    const [upstream,approved] = await Promise.all([fetch(feeds + route[1] + ".json?minute=" + minute, {
      redirect: "manual",
    }), approvedJobs()]);
    if (
      !upstream.ok ||
      !/^(text\/plain|application\/json)/i.test(
        upstream.headers.get("content-type") || "",
      )
    ) {
      return new Response("Data temporarily unavailable", { status: 503 });
    }
    const response = new Response(JSON.stringify(combineJobs(await upstream.json(),approved)), {
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "public, max-age=0, s-maxage=60, must-revalidate",
        "X-RwandaJobs-Backend": "cloudflare-feeds-v2",
        "X-Content-Type-Options": "nosniff",
      },
    });
    if (approved !== null) ctx.waitUntil(cache.put(key, response.clone()));
    return response;
  },
};
