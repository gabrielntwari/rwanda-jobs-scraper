// Filled by the private backend deployment after its readiness check.
const accounts = "";
const feeds =
  "https://raw.githubusercontent.com/gabrielntwari/rwanda-jobs-scraper/public-feeds/feeds/";
const previous = "https://rwanda-jobs-scraper.onrender.com";
const noStore = {
  "Cache-Control": "private, no-store",
  "Referrer-Policy": "no-referrer",
};

async function account(request, url) {
  // Keep old sign-ins reachable until the Supabase account service is ready.
  if (!accounts) {
    return new Response(null, {
      status: 303,
      headers: { ...noStore, Location: previous + "/alerts" + url.search },
    });
  }
  if (!["GET", "POST"].includes(request.method)) {
    return new Response(null, { status: 405 });
  }
  if (
    request.method === "POST" && request.headers.get("Origin") !== url.origin
  ) {
    return new Response("Invalid origin", { status: 403, headers: noStore });
  }
  const headers = new Headers();
  for (const name of ["content-type"]) {
    if (request.headers.has(name)) headers.set(name, request.headers.get(name));
  }
  const cookies = (request.headers.get("cookie") || "").split(/; */)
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
      res.headers.get("x-saved") === "1" ? "/alerts?saved=1" : "/alerts",
    );
  }
  for (const key of ["form", "session"]) {
    const value = res.headers.get("x-rj-" + key);
    const clear = value === "clear" && key === "session";
    if (!clear && !/^[A-Za-z0-9_-]{43}$/.test(value || "")) continue;
    const age = key === "form"
      ? ""
      : clear
      ? "; Max-Age=0"
      : "; Max-Age=2592000";
    out.append(
      "Set-Cookie",
      "__Host-rj-" + key + "=" + (clear ? "" : value) +
        "; Path=/; Secure; HttpOnly; SameSite=Lax" + age,
    );
  }
  return new Response(redirect ? null : res.body, {
    status: redirect ? 303 : res.status,
    headers: out,
  });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const { pathname } = url;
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
