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

async function rating(request, url) {
  const headers = new Headers();
  if (request.method === "POST") {
    if (request.headers.get("Origin") !== url.origin)
      return new Response(null, { status: 403, headers: noStore });
    const stars = request.headers.get("x-rj-stars") || "";
    if (!/^[1-5]$/.test(stars))
      return new Response(null, { status: 400, headers: noStore });
    headers.set("x-rj-stars", stars);
  } else if (request.method !== "GET")
    return new Response(null, { status: 405, headers: noStore });
  const session = (request.headers.get("cookie") || "")
    .split(/; */)
    .find((c) => /^__Host-rj-session=[A-Za-z0-9_-]{43}$/.test(c));
  if (session) headers.set("x-rj-cookies", session);
  else if (request.method === "POST")
    return new Response(null, { status: 401, headers: noStore });
  const result = await fetch(accounts + "?rating", {
    method: request.method,
    headers,
    redirect: "manual",
  });
  if (
    !result.ok ||
    !result.headers.get("content-type")?.includes("application/json")
  )
    return new Response(null, {
      status: result.status === 401 ? 401 : 503,
      headers: noStore,
    });
  const { votes, average, mine } = await result.json();
  return new Response(JSON.stringify({ votes, average, mine }), {
    headers: { ...noStore, "Content-Type": "application/json" },
  });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const { pathname } = url;
    if (pathname === "/api/rating") return rating(request, url);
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
