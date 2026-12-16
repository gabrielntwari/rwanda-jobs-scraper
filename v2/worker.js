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
        "\n\nAll matches and preferences\nhttps://rwandajobs.pages.dev/alerts#matches\n\nUnsubscribe\nhttps://rwandajobs.pages.dev/alerts?unsubscribe=" +
        stop;
      let binary = "";
      for (const byte of new TextEncoder().encode(
        body.replace(/\r?\n/g, "\r\n"),
      ))
        binary += String.fromCharCode(byte);
      await command(
        [
          "From: RwandaJobs <" + sender + ">",
          "To: " + address,
          "Subject: RwandaJobs - " +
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
        "From: RwandaJobs <" + sender + ">",
        "To: " + address,
        "Subject: Your RwandaJobs confirmation code",
        "",
        "Use " +
          code +
          " to " +
          (reset ? "reset your password" : "verify your email") +
          " on RwandaJobs.",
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
const noStore = {
  "Cache-Control": "private, no-store",
  "Referrer-Policy": "same-origin",
};

async function account(request, url) {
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
  if (![200, 400, 403, 409, 429, 503].includes(res.status)) {
    return new Response("Account service unavailable", {
      status: 503,
      headers: noStore,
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
      url.searchParams.get("next") === "rating" &&
        /^[A-Za-z0-9_-]{43}$/.test(res.headers.get("x-rj-session") || "")
        ? "/#rating"
        : res.headers.get("x-saved") === "1"
          ? "/alerts?saved=1"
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
  return new Response(redirect ? null : res.body, {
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
async function directory(request) {
  if (!["GET", "HEAD"].includes(request.method))
    return new Response(null, { status: 405 });
  const feed = await fetch(feeds + "jobs.json", { cf: { cacheTtl: 300 } });
  if (!feed.ok)
    return new Response("Listings temporarily unavailable", { status: 503 });
  const { rows } = await feed.json();
  const groups = new Map();
  const escape = (s) =>
    String(s || "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  for (const r of rows) {
    if (
      r.category !== "Employment" ||
      !(Date.parse(r.deadline || r.archive_at) > Date.now()) ||
      !/^https?:\/\//i.test(r.source_url)
    )
      continue;
    const district = r.district || "Other locations";
    if (!groups.has(district)) groups.set(district, []);
    groups.get(district).push(r);
  }
  const places = [...groups.keys()].sort();
  const links = places
    .map(
      (p, i) =>
        '<a href="#place-' +
        i +
        '">' +
        escape(p) +
        " (" +
        groups.get(p).length +
        ")</a>",
    )
    .join("");
  const sections = places
    .map(
      (p, i) =>
        '<section id="place-' +
        i +
        '"><h2>' +
        escape(p) +
        "</h2>" +
        groups
          .get(p)
          .sort((a, b) => (a.deadline || "z").localeCompare(b.deadline || "z"))
          .map(
            (r) =>
              '<article><a rel="noopener" href="' +
              escape(r.source_url) +
              '">' +
              escape(r.title) +
              "</a><div>" +
              escape(r.company) +
              (r.deadline
                ? " · Apply by " + escape(r.deadline.slice(0, 10))
                : "") +
              "</div></article>",
          )
          .join("") +
        '<a href="#top">Back to locations ↑</a></section>',
    )
    .join("");
  return new Response(
    `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Current jobs in Rwanda by location | RwandaJobs</title><meta name="description" content="Explore vacancies in Kigali and across Rwanda by location. Compare employers and deadlines and open the original application page.">
<link rel="canonical" href="https://rwandajobs.pages.dev/jobs-in-rwanda/"><link rel="stylesheet" href="/assets/operations.css"></head>
<body id="top"><main><header><a href="/">RwandaJobs</a><a href="/alerts">Job alerts</a></header>
<div class="hero"><h1>Jobs in Rwanda by location</h1>Choose a location, then open a job title to check the employer’s application instructions.</div>
<nav>${links || "No open positions right now."}</nav>${sections}</main></body></html>`,
    {
      headers: {
        "content-type": "text/html; charset=utf-8",
        "cache-control": "public, max-age=120",
      },
    },
  );
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const { pathname } = url;
    // Keep the exact Search Console URL despite Pages HTML redirects.
    if (url.hostname === "rwandajobs.pages.dev" && pathname === "/googlef7c740cf8c73e24f.html") {
      return new Response("google-site-verification: googlef7c740cf8c73e24f.html", {
        headers: { "Content-Type": "text/html; charset=utf-8" },
      });
    }
    if (pathname === "/api/account-mail") return accountMail(request, env);
    if (pathname === "/api/rating") return rating(request, url, env);
    if (pathname === "/jobs-in-rwanda/") return directory(request);
    if (pathname === "/jobs-in-rwanda")
      return Response.redirect(url.origin + "/jobs-in-rwanda/", 301);
    if (pathname === "/admin") {
      if (request.method !== "GET") return new Response(null, { status: 405 });
      url.search = "?admin";
      return account(request, url);
    }
    if (pathname === "/alerts") return account(request, url);
    if (!pathname.startsWith("/api/")) return env.ASSETS.fetch(request);
    const route = /^\/api\/(jobs|insights|sources|archive)$/.exec(pathname);
    if (request.method !== "GET" || !route) {
      return new Response("Not found", { status: 404 });
    }
    const key = new URL(pathname + "?version=2", url).href;
    const cache = caches.default;
    const hit = await cache.match(key);
    if (hit) return hit;
    const upstream = await fetch(feeds + route[1] + ".json", {
      redirect: "manual",
    });
    if (
      !upstream.ok ||
      !/^(text\/plain|application\/json)/i.test(
        upstream.headers.get("content-type") || "",
      )
    ) {
      return new Response("Data temporarily unavailable", { status: 503 });
    }
    const response = new Response(upstream.body, {
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "public, max-age=300",
        "X-RwandaJobs-Backend": "cloudflare-feeds-v2",
        "X-Content-Type-Options": "nosniff",
      },
    });
    ctx.waitUntil(cache.put(key, response.clone()));
    return response;
  },
};
