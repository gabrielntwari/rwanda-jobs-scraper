export default {
  async fetch(request, env, ctx) {
    const { pathname } = new URL(request.url);
    if (!pathname.startsWith("/api/")) return env.ASSETS.fetch(request);
    if (
      request.method !== "GET" ||
      !/^\/api\/(jobs|insights|sources|archive)$/.test(pathname)
    )
      return new Response("Not found", { status: 404 });
    const url = new URL(pathname, request.url);
    const cache = caches.default;
    const hit = await cache.match(url.href);
    if (hit) return hit;
    const upstream = await fetch(
      "https://rwanda-jobs-scraper.onrender.com/v2" + pathname,
      { redirect: "manual" },
    );
    if (
      !upstream.ok ||
      !upstream.headers.get("content-type")?.includes("application/json")
    )
      return new Response("Unavailable", { status: 503 });
    const response = new Response(upstream.body, {
      headers: {
        "Content-Type": "application/json",
        "Cache-Control": "public, max-age=300",
      },
    });
    ctx.waitUntil(cache.put(url.href, response.clone()));
    return response;
  },
};
