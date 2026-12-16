// Only cache the V2 shell and immutable assets. Never intercept account traffic.
const name = "rw2-shell-3";
self.addEventListener("install", (e) =>
  e.waitUntil(
    caches
      .open(name)
      .then((c) =>
        c.addAll(["./offline/", "./icon-192.png", "./icon-512.png"]),
      ),
  ),
);
self.addEventListener("activate", (e) =>
  e.waitUntil(Promise.all(["rw2-shell-1","rw2-shell-2"].map(k=>caches.delete(k)))),
);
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
        if (res.ok && url !== base) await store.put(url, res.clone());
        return res;
      } catch (error) {
        if (url === base) return store.match(new URL("offline/", base));
        if (old) return old;
        throw error;
      }
    })(),
  );
});
self.addEventListener('notificationclick',event=>{
 if(event.notification.tag!=='rj-deadline')return;
 event.notification.close();
 event.waitUntil(self.clients.openWindow('/?view=due'));
});
