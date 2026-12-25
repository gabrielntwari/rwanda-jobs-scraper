import { readFileSync } from "node:fs";
import assert from "node:assert/strict";
import test from "node:test";
const src = readFileSync(new URL("../v2/worker.js", import.meta.url), "utf8")
  .replace(
    'import { connect } from "cloudflare:sockets";',
    "const connect = (...args) => globalThis.testConnect(...args);",
  )
  .replace('const accounts = "";', 'const accounts = "https://example.org";');
const worker = (
  await import(
    "data:text/javascript;base64," + Buffer.from(src).toString("base64")
  )
).default;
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
  assert.equal(res.headers.get("Referrer-Policy"), "same-origin");
  assert.equal(res.headers.get("location"), "/alerts");
  assert.equal(res.headers.has("x-rj-session"), false);
  assert.equal(res.headers.getSetCookie().length, 2);
  for (const cookie of res.headers.getSetCookie()) {
    assert.match(cookie, /Secure; HttpOnly; SameSite=Lax/);
  }
});
test("guest and account votes are signed and restricted to same-origin requests", async (t) => {
  const origin = "https://rwandajobs.pages.dev";
  const env = { MAIL_APP_PASSWORD: "example-key" };
  const send = (score, from = origin, cookie = "", config = env) =>
    worker.fetch(
      new Request(origin + "/api/rating", {
        method: "POST",
        headers: {
          origin: from,
          cookie,
          "x-rj-stars": score,
          "x-rj-note": "Hello",
          "x-rj-bucket": "fake",
        },
      }),
      config,
    );
  const mock = t.mock.method(globalThis, "fetch", async (_, opts) => {
    const h = opts.headers;
    const payload = [
      "rating",
      h.get("x-rj-time"),
      h.get("x-rj-bucket"),
      h.get("x-rj-cookies"),
      "4",
      "Hello",
    ];
    const key = createHash("sha256").update("rj-mail-v1:example-key").digest();
    assert.equal(
      h.get("x-rj-proof"),
      createHmac("sha256", key).update(JSON.stringify(payload)).digest("hex"),
    );
    assert.notEqual(h.get("x-rj-bucket"), "fake");
    assert.ok(!payload[3].includes("other"));
    return Response.json({
      votes: 1,
      average: 4,
      mine: 4,
      signedIn: payload[3].includes("session="),
    });
  });
  assert.equal((await send("6")).status, 400);
  assert.equal((await send("4", "https://example.org")).status, 403);
  assert.equal(
    (
      await send("4", origin, "", {
        ...env,
        TURNSTILE_SITE_KEY: "x",
        TURNSTILE_SECRET_KEY: "y",
      })
    ).status,
    403,
  );
  assert.equal(mock.mock.callCount(), 0);
  const guest = await send("4");
  const cookie = guest.headers.get("set-cookie");
  assert.match(
    cookie,
    /^__Host-rj-guest=[\w-]{43};.*Secure; HttpOnly; SameSite=Lax/,
  );
  assert.equal(
    (await send("4", origin, cookie.split(";")[0])).headers.has("set-cookie"),
    false,
  );
  const res = await send(
    "4",
    origin,
    "test=other; __Host-rj-session=" + "a".repeat(43),
  );
  assert.equal((await res.json()).mine, 4);
  assert.match(res.headers.get("cache-control"), /no-store/);
});
import { createHash, createHmac } from "node:crypto";
test("only signed current requests can deliver a code over TLS", async () => {
  const key = "example-key";
  const derived = createHash("sha256")
    .update("rj-mail-v1:" + key)
    .digest();
  const writes = [];
  globalThis.testConnect = (target, opts) => {
    assert.equal(opts.secureTransport, "on");
    assert.equal(target.hostname, "smtp.gmail.com");
    return {
      readable: new ReadableStream({
        start(c) {
          c.enqueue(
            new TextEncoder().encode(
              "220 ok\r\n250-first\r\n250 ok\r\n235 ok\r\n250 ok\r\n250 ok\r\n354 ok\r\n250 ok\r\n",
            ),
          );
        },
      }),
      writable: new WritableStream({
        write(chunk) {
          writes.push(new TextDecoder().decode(chunk));
        },
      }),
      close: async () => {},
    };
  };
  const call = (time, valid = true, extra = {}) => {
    const body = JSON.stringify({
      time,
      address: "user@example.invalid",
      code: "123456ABCD",
      reset: true,
      ...extra,
    });
    const signature = createHmac("sha256", derived).update(body).digest("hex");
    return worker.fetch(
      new Request("https://example.org/api/account-mail", {
        method: "POST",
        body,
        headers: { "x-rj-signature": valid ? signature : "0".repeat(64) },
      }),
      { MAIL_APP_PASSWORD: key },
    );
  };
  assert.equal((await call(Date.now(), false)).status, 403);
  assert.equal((await call(1)).status, 403);
  assert.equal(writes.length, 0);
  assert.equal((await call(Date.now())).status, 204);
  assert.match(writes.at(-1), /123456ABCD to reset your password/);
  const jobs = Array.from(
    { length: 6 },
    (_, i) => "Analyst " + i + " – Kigali",
  );
  assert.equal(
    (await call(Date.now(), true, { jobs, stop: "a".repeat(43) })).status,
    204,
  );
  assert.match(writes.at(-1), /6 new matches/);
  const body = Buffer.from(
    writes.at(-1).split("\r\n\r\n")[1],
    "base64",
  ).toString();
  for (const job of jobs) assert.ok(body.includes(job));
  assert.match(body, /Unsubscribe/);
  delete globalThis.testConnect;
});
test("admin requests cannot override the route or cache private content", async (t) => {
  const mock = t.mock.method(globalThis, "fetch", async (url) => {
    assert.equal(new URL(url).search, "?admin");
    return new Response("Restricted", { status: 403 });
  });
  const res = await worker.fetch(
    new Request("https://jobentra.pages.dev/admin?rating"),
  );
  assert.equal(res.status, 403);
  assert.match(res.headers.get("cache-control"), /no-store/);
  assert.match(res.headers.get("x-robots-tag"), /noindex/);
  assert.equal(mock.mock.callCount(), 1);
});
test("directory renders safe current employment links", async (t) => {
  const job = {
    title: "Test <role>",
    district: "Kigali",
    category: "Employment",
    deadline: "2099-01-01",
    source_url: "https://example.org",
  };
  t.mock.method(globalThis, "fetch", async () =>
    Response.json({
      rows: [
        job,
        { ...job, title: "Expired", deadline: "2000-01-01" },
        { ...job, title: "Unsafe", source_url: "javascript:void(0)" },
      ],
    }),
  );
  const res = await worker.fetch(
    new Request("https://jobentra.pages.dev/jobs-in-rwanda/"),
  );
  const html = await res.text();
  assert.match(html, /Test &lt;role&gt;/);
  assert.doesNotMatch(html, /Expired|Unsafe/);
});
test("Search Console verification is served directly on production", async () => {
  const file = "googlef7c740cf8c73e24f.html";
  const res = await worker.fetch(new Request("https://rwandajobs.pages.dev/" + file));
  assert.equal(res.status, 200);
  assert.equal(await res.text(), "google-site-verification: " + file);
});
test("sitemap and vacancy pages follow active listings and verified descriptions", async t => {
  const origin = "https://jobentra.pages.dev";
  const job = {title:"Health officer",company:"Example",category:"Employment",district:"Kigali",industry:"Healthcare",deadline:"2099-01-01T23:59:59+02:00",source_url:"https://jobnziza.com/read_job_post/officer"};
  const schema = {"@type":"JobPosting",title:job.title,url:job.source_url,hiringOrganization:{name:job.company},jobLocation:{address:{addressCountry:"RW",addressLocality:"Kigali"}},datePosted:"2026-01-01",validThrough:"2099-01-01"};
  t.mock.method(globalThis,"fetch",async url=>url.endsWith("postings.json") ?
    Response.json({[job.source_url]:{...schema,description:"Experience required. Apply online. ".repeat(20)}}) :
    Response.json({rows:[job]}));
  const get = p=>worker.fetch(new Request(origin+p));
  const map = await (await get("/sitemap.xml")).text();
  assert.match(map,/location\/kigali/);
  assert.match(map,/industry\/healthcare/);
  const path=map.match(/\/opportunity\/health-officer-\w+\//)[0];
  assert.match(await (await get(path)).text(), /<strong>Application website<\/strong>jobnziza\.com<\/article>/);
  assert.match(await (await get(path)).text(),/JobPosting/);
  schema.title="Different role";
  assert.doesNotMatch(await (await get(path)).text(),/JobPosting/);
  job.deadline="2000-01-01";
  assert.equal((await get(path)).status,404);
  assert.doesNotMatch(await (await get("/sitemap.xml")).text(),/health-officer/);
});
test("reports require a private account response and never use the shared cache",async t=>{
 let allowed=false;
 t.mock.method(globalThis,"fetch",async url=>{
  assert.match(url,/\?report=(sources|archive|insights)$/);
  return allowed?Response.json({rows:[]}):new Response("Denied",{status:403});
 });
 for(const kind of ['sources','archive','insights']){
  for(allowed of [false,true]){
   const res=await worker.fetch(new Request('https://rwandajobs.pages.dev/api/'+kind+'?override=jobs'));
   assert.equal(res.status,allowed?200:403);
   assert.match(res.headers.get('cache-control'),/private, no-store/);
  }
 }
});

test("manual jobs refresh replaces a stale edge copy and uses a bounded upstream URL", async t => {
  const old = globalThis.caches;
  t.after(() => { globalThis.caches = old; });
  let cached = new Response("old");
  globalThis.caches = { default: {
    match: async () => cached.clone(),
    put: async (_, value) => { cached = value; },
  }};
  const read = query => worker.fetch(new Request("https://rwandajobs.pages.dev/api/jobs"+query), {}, {waitUntil() {}});
  t.mock.method(globalThis,"fetch",async url => {
    if(url.endsWith("?approved")) return Response.json({approved:[]});
    assert.match(url,/jobs\.json\?minute=\d+$/);
    return Response.json({rows:[],updated:1});
  });
  assert.equal(await (await read("")).text(),"old");
  const fresh = await read("?refresh=1&ignored=abc");
  assert.equal((await fresh.json()).updated,1);
  assert.match(fresh.headers.get("cache-control"),/max-age=0/);
  assert.equal((await (await read("")).json()).updated,1);
});

test("legacy links move to the same JobEntra page without redirect loops", async () => {
  for (const path of ["/", "/alerts?mode=login", "/opportunity/example/?q=a%20b&x=2", "//example.org/"]) {
    for (const method of ["GET", "HEAD"]) {
      const res = await worker.fetch(new Request("https://rwandajobs.pages.dev" + path, {method}));
      assert.equal(res.status, 301);
      assert.equal(res.headers.get("location"), "https://jobentra.pages.dev" + path);
    }
  }
  const res = await worker.fetch(new Request("https://jobentra.pages.dev/"), {ASSETS:{fetch:()=>new Response("ok")}});
  assert.equal(res.status, 200);
});
test("JobEntra serves the new Google ownership file directly", async () => {
  const file = "googleec95ba1539df1097.html";
  const response = await worker.fetch(new Request("https://jobentra.pages.dev/" + file));
  assert.equal(response.status, 200);
  assert.equal(await response.text(), "google-site-verification: " + file);
});
test("employer and seeker views return separate signed-in HTML", async t => {
  const html = '<header></header><div class="banner"></div><section><div><form><button value="logout">Sign out</button></form></div><details id="employers" open><form>submit_job</form></details><details id="reviews">admin review</details><div class="inbox">Notifications</div><h2>Job preferences</h2></section>';
  t.mock.method(globalThis, "fetch", async () => new Response(html));
  for (const path of ["/vacancies", "/alerts?employers", "/alerts?reviews", "/alerts"]) {
    const body = await (await worker.fetch(new Request("https://jobentra.pages.dev" + path))).text();
    assert.equal(body.includes("submit_job"), path !== "/alerts");
    assert.equal(body.includes("admin review"), path !== "/alerts");
    assert.equal(body.includes("Notifications"), path === "/alerts");
    assert.equal(body.includes("Job preferences"), path === "/alerts");
  }
});

test("talent rejects foreign writes and form submissions", async () => {
  const site = "https://jobentra.pages.dev";
  for (const [origin, type, status] of [
    ["https://example.org", "application/json", 403],
    [site, "application/x-www-form-urlencoded", 415],
  ]) {
    const response = await worker.fetch(new Request(site + "/api/talent", {
      method: "POST",
      headers: {origin, "content-type": type},
      body: "{}",
    }));
    assert.equal(response.status, status);
  }
});

test("current approvals replace stale submissions without exposing account data", async t => {
  const old = globalThis.caches;
  t.after(() => {globalThis.caches=old});
  globalThis.caches={default:{put:async()=>{}}};
  const job={title:"Engineer",company:"Example",source_url:"https://example.org/jobs",deadline:"2099-01-01",owner_id:123,email:"private"};
  let approved=[job,job,{...job,title:"Expired",deadline:"2001-01-01"}];
  t.mock.method(globalThis,"fetch",async url=>url.endsWith("?approved")?
    approved ? Response.json({approved}) : new Response("Unavailable",{status:503}) :
    Response.json({rows:[{source:"Employer submission",title:"Withdrawn"},{source:"Board",title:"Analyst",company:job.company,source_url:job.source_url}]}));
  const load=async()=> (await worker.fetch(new Request("https://jobentra.pages.dev/api/jobs?refresh=1"),{},{waitUntil(){}})).json();
  const result=await load();
  assert.deepEqual(result.rows.map(r=>r.title),["Analyst","Engineer"]);
  assert.doesNotMatch(JSON.stringify(result),/private|owner_id/);
  approved=[];
  assert.equal((await load()).rows.length,1);
  approved=null;
  assert.equal((await load()).employerFeedUnavailable,true);
});
