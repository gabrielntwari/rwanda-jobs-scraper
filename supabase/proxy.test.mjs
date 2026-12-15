import { readFileSync } from "node:fs";
import assert from "node:assert/strict";
import test from "node:test";
const src = readFileSync(new URL("../v2/worker.js", import.meta.url), "utf8")
  .replace('const accounts = "";', 'const accounts = "https://example.org";');
const worker = (await import(
  "data:text/javascript;base64," + Buffer.from(src).toString("base64")
)).default;
test("private cookies stay scoped and cross-origin writes are blocked", async (t) => {
  const token = "x".repeat(43);
  const origin = "https://rwandajobs.pages.dev";
  const send = (from) =>
    worker.fetch(
      new Request(origin + "/alerts", {
        method: "POST",
        headers: {
          origin: from,
          cookie: "secret=private; __Host-rj-form=" + token,
        },
      }),
    );
  const mock = t.mock.method(globalThis, "fetch", async (_, opts) => {
    assert.equal(opts.headers.get("x-rj-cookies"), "__Host-rj-form=" + token);
    assert.equal(opts.headers.has("cookie"), false);
    return new Response("", {
      headers: {
        "x-rj-session": token,
        "x-rj-form": token,
        "x-rj-redirect": "1",
      },
    });
  });
  assert.equal((await send("https://example.net")).status, 403);
  assert.equal(mock.mock.callCount(), 0);
  const res = await send(origin);
  assert.equal(res.status, 303);
  assert.equal(res.headers.get("location"), "/alerts");
  assert.equal(res.headers.has("x-rj-session"), false);
  assert.equal(res.headers.getSetCookie().length, 2);
  for (const cookie of res.headers.getSetCookie()) {
    assert.match(cookie, /Secure; HttpOnly; SameSite=Lax/);
  }
});
