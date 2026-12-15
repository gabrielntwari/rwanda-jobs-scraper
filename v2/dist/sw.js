// Only cache the V2 shell and immutable assets. Never intercept account traffic.
const name = "rw2-shell-1";
self.addEventListener("activate", (e) => e.waitUntil(self.clients.claim()));
self.addEventListener("fetch", (e) => {
  const base = self.registration.scope,
    url = e.request.url;
  if (
    e.request.method !== "GET" ||
    !(url === base || url.startsWith(base + "_next/static/"))
  )
    return;
  e.respondWith(
    (async () => {
      const store = await caches.open(name);
      const old = await store.match(url);
      if (old && url !== base) return old;
      try {
        const res = await fetch(e.request);
        if (res.ok) await store.put(url, res.clone());
        return res;
      } catch (error) {
        if (old) return old;
        throw error;
      }
    })(),
  );
});
