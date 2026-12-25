// Private V2 accounts. Use existing Werkzeug hashes, sessions and job_alerts tables.
import postgres from "npm:postgres@3.4.7";
import templates from "npm:nunjucks@3.2.4";
import {
  createHash,
  createHmac,
  randomBytes,
  scryptSync,
  timingSafeEqual,
} from "node:crypto";
import { Buffer } from "node:buffer";
import { validProfile, sharedProfile } from "./talent.ts";
import view from "./view.ts";

const sql = postgres(Deno.env.get("SUPABASE_DB_URL")!, {
  prepare: false,
  max: 1,
  idle_timeout: 5,
  connect_timeout: 8,
});
const render = new templates.Environment([], { autoescape: true });
const random = () => randomBytes(32).toString("base64url");
const hash = (s: string) => createHash("sha256").update(s).digest("hex");
async function password(value: string, salt: string) {
  const bytes = scryptSync(value, salt, 64, {
    N: 32768,
    r: 8,
    p: 1,
    maxmem: 67108864,
  });
  return "scrypt:32768:8:1$" + salt + "$" + bytes.toString("hex");
}
function equal(a: string, b: string) {
  const enc = new TextEncoder();
  return enc.encode(a).length === enc.encode(b).length &&
    timingSafeEqual(enc.encode(a), enc.encode(b));
}
const source =
  "https://raw.githubusercontent.com/gabrielntwari/rwanda-jobs-scraper/public-feeds/feeds/jobs.json";
async function inbox(account: any) {
  const { prefs, since } = account;
  const response = await fetch(source, { redirect: "error" });
  if (!response.ok) return null;
  const rows = (await response.json()).rows;
  const match = (words: string[], text: string) =>
    !words.length ||
    words.some((w) => text.toLowerCase().includes(w.toLowerCase()));
  const items = rows.filter((r: any) =>
    Date.parse(r.deadline || r.archive_at) > Date.now() &&
    /^https?:\/\//i.test(r.source_url) && prefs.types.includes(r.category) &&
    match(prefs.keywords, r.title + " " + r.company) &&
    match(prefs.locations, r.district || "Rwanda") &&
    match(prefs.sectors, [r.industry, r.job_function].join(" "))
  )
    .map((r: any) => ({
      title: r.title,
      company: r.company || "Employer unspecified",
      location: r.district || "Rwanda",
      url: r.source_url,
      role: r.company && r.deadline
        ? [r.company, r.title, r.district || "", r.deadline.slice(0, 10)].map(
          (x) => x.trim().toLowerCase(),
        ).join("|")
        : null,
      deadline: r.deadline?.slice(0, 10),
      new: Date.parse(r.added + "T00:00:00+02:00") >= Date.parse(since),
    }));
  return {
    items,
    total: items.length,
    new: items.filter((x: any) => x.new).length,
  };
}
function preferences(form: FormData) {
  const types = view.types.filter((t) =>
    form.has("all_types") || form.getAll("types").includes(t)
  );
  if (!types.length) return null;
  const prefs: Record<string, string[]> = { types };
  for (const field of ["keywords", "locations", "sectors"]) {
    const raw = String(form.get(field) || "").trim();
    prefs[field] = form.has("all_" + field) || /^all$/i.test(raw)
      ? []
      : [...new Set(raw.split(",").map((s) => s.trim()).filter(Boolean))];
    if (prefs[field].length > 12 || prefs[field].some((s) => s.length > 80)) {
      return null;
    }
  }
  return prefs;
}
function validPush(sub: any) {
  return typeof sub.endpoint === "string" &&
    /^https:\/\/(?:fcm\.googleapis\.com|updates\.push\.services\.mozilla\.com|push\.services\.mozilla\.com|web\.push\.apple\.com)\/[A-Za-z0-9:_./%=-]+$/
      .test(sub.endpoint) &&
    /^[a-zA-Z0-9_-]{87}$/.test(sub.keys?.p256dh) &&
    /^[a-zA-Z0-9_-]{22}$/.test(sub.keys?.auth);
}
const mailKey = Deno.env.get("RJ_MAIL_KEY");
async function sendSigned(body: string) {
  if (!mailKey) throw Error("Missing signing key");
  const signature = createHmac("sha256", Buffer.from(mailKey, "hex")).update(
    body,
  ).digest("hex");
  const result = await fetch(
    "https://rwandajobs.pages.dev/api/account-mail",
    {
      method: "POST",
      redirect: "error",
      headers: {
        "x-rj-signature": signature,
        "content-type": "application/json",
      },
      body,
      signal: AbortSignal.timeout(12000),
    },
  );
  if (result.status !== 204) throw Error("Deferred");
}
async function deliverMatches(id: string, version: string) {
  if (!mailKey) return;
  const [saved] =
    await sql`SELECT prefs,since FROM job_alerts.accounts WHERE id=${id} AND verified AND enabled AND stop_key=${version}`;
  if (!saved) return;
  const matches = await inbox(saved);
  if (!matches?.total) return;
  await sql.begin(async (tx) => {
    const [account] =
      await tx`SELECT email FROM job_alerts.accounts WHERE id=${id} AND verified AND enabled AND stop_key=${version} FOR UPDATE`;
    if (!account) return;
    const [budget] =
      await tx`SELECT count(DISTINCT (account,sent_at)) AS n FROM job_alerts.deliveries WHERE fingerprint LIKE 'email:%' AND sent_at>now()-interval '24 hours'`;
    if (Number(budget.n) >= 80) return;
    const sent = new Set(
      (await tx`SELECT fingerprint FROM job_alerts.deliveries WHERE account=${id}`)
        .map((r) => r.fingerprint),
    );
    const receipts: string[] = [];
    const jobs: string[] = [];
    for (const item of matches.items) {
      const keys = ["email:" + hash(item.url.trim())];
      if (item.role) keys.push("role:" + hash(item.role));
      if (keys.some((k) => sent.has(k))) continue;
      keys.forEach((k) => sent.add(k));
      receipts.push(...keys);
      jobs.push(
        [
          item.title,
          item.company,
          item.location,
          item.deadline ? "Deadline " + item.deadline : "",
          item.url,
        ].filter(Boolean).join("\n"),
      );
      if (jobs.length === 50) break;
    }
    if (!jobs.length) return;
    await tx`INSERT INTO job_alerts.deliveries(account,fingerprint) SELECT ${id}::bigint,unnest(${receipts}::text[])`;
    const body = JSON.stringify({
      time: Date.now(),
      address: account.email,
      jobs,
      stop: version,
    });
    await sendSigned(body);
    await tx`UPDATE job_alerts.accounts SET last_digest=now() WHERE id=${id}`;
  });
}
async function deliverCode(account: string, binding: string) {
  if (!mailKey) return;
  await sql.begin(async (tx) => {
    const [pending] =
      await tx`SELECT a.email FROM job_alerts.mail_codes c JOIN job_alerts.accounts a ON a.id=c.account
      WHERE c.account=${account} AND c.binding=${binding} AND c.issued IS NULL
      AND c.requested>now()-interval '1 minute' FOR UPDATE OF c SKIP LOCKED`;
    if (!pending) return;
    const code = randomBytes(5).toString("hex").toUpperCase();
    const body = JSON.stringify({
      time: Date.now(),
      address: pending.email,
      code,
      reset: binding === "reset",
    });
    await sendSigned(body);
    await tx`UPDATE job_alerts.mail_codes SET issued=clock_timestamp(),digest=${
      hash(binding + code)
    } WHERE account=${account}`;
  });
}
// Check only verified addresses loaded from the active session.
const adminHashes = new Set([
  "e89561b02bdc1c255624bea8e3b69a066243bd14186cae5aab51114380d0de6d",
  "6cc5ea99cd6e9833b50b85458e68e6b7eea3e82f6fed695c25744c4553fd32cc",
]);
async function dashboard() {
  const [a] =
    await sql`SELECT count(*)::int total,count(*) filter(where verified)::int verified,
 count(*) filter(where not verified)::int pending,count(*) filter(where verified and enabled)::int enabled,
 count(*) filter(where registered_at is null)::int undated,
 count(*) filter(where registered_at>=now()-interval '24 hours')::int as day,
 count(*) filter(where registered_at>=now()-interval '7 days')::int as week,
 count(*) filter(where registered_at>=now()-interval '30 days')::int as month,
 (select round(avg(stars),2) from job_alerts.ratings) score,(select count(*)::int from job_alerts.ratings) votes FROM job_alerts.accounts`;
  const ratings =
    await sql`SELECT n stars,count(r.stars)::int votes FROM generate_series(1,5) n LEFT JOIN job_alerts.ratings r ON r.stars=n GROUP BY n ORDER BY n DESC`;
  const groups =
    await sql`SELECT g.kind,count(stars)::int votes,round(avg(stars),2) score FROM (VALUES ('Verified account'),('Unverified account'),('Guest')) g(kind) LEFT JOIN job_alerts.ratings USING(kind) GROUP BY g.kind ORDER BY g.kind`;
  const notes =
    await sql`SELECT kind,stars,note,to_char(rated_at at time zone 'Africa/Kigali','DD Mon YYYY HH24:MI') stamp FROM job_alerts.ratings WHERE note IS NOT NULL ORDER BY rated_at DESC LIMIT 30`;
  const [d] =
    await sql`select count(distinct (account,sent_at)) filter(where fingerprint like 'email:%') emails,
 count(distinct account) filter(where fingerprint like 'email:%') recipients,
 count(*) filter(where fingerprint like 'email:%') matches,
 count(distinct (account,sent_at)) filter(where fingerprint like 'push:%') push,
 count(distinct (account,sent_at)) filter(where fingerprint like 'tg:%') telegram
 from job_alerts.deliveries where sent_at>=now()-interval '24 hours'`;
  const [runs] =
    await sql`select count(*) filter(where status='completed') ok,count(*) filter(where status='failed') errors,
 to_char(max(started_at) at time zone 'Africa/Kigali','DD Mon HH24:MI') latest
 from public.scraper_runs where started_at>=now()-interval '24 hours'`;
  const failures = await sql`select source,count(*) over()::int total,
 to_char(started_at at time zone 'Africa/Kigali','DD Mon YYYY HH24:MI') started,
 case when error_message ~ '^HTTP [0-9]{3}' then left(error_message,8)
 when error_message ilike '%timeout%' then 'Timeout'
 when error_message ilike '%robots%' then 'Access policy'
 when error_message ilike '%layout%' then 'Check layout'
 when error_message='gaierror' then 'DNS error'
 when error_message='SSLError' then 'TLS error'
 else 'Check logs' end reason
 from (select distinct on (lower(source)) source,status,started_at,error_message from public.scraper_runs
 order by lower(source),started_at desc) latest where status='failed' order by started_at desc limit 50`;
  const [queue]=await sql`SELECT count(*)::int AS pending FROM job_alerts.submissions WHERE status='Pending' AND deadline >= (now() AT TIME ZONE 'Africa/Kigali')::date`;
  const history=await sql`SELECT admin_id::text AS actor,action,subject_id::text AS subject,
    to_char(recorded_at AT TIME ZONE 'Africa/Kigali','YYYY-MM-DD HH24:MI') AS stamp
    FROM (SELECT admin_id,action,subject_id,recorded_at FROM job_alerts.review_events
      UNION ALL SELECT admin_id,'Viewed profile',owner_id,viewed_at FROM job_alerts.profile_views) events
    ORDER BY recorded_at DESC LIMIT 100`;
  const trend=await sql`SELECT to_char(started_at AT TIME ZONE 'Africa/Kigali','YYYY-MM-DD') AS day,
    count(*) filter(where status='failed')::int AS failed,count(*) filter(where status='completed')::int AS completed
    FROM public.scraper_runs WHERE started_at>=now()-interval '31 days' GROUP BY 1 ORDER BY 1`;
  return render.renderString(view.admin, {
    queue,history,trend,
    a,
    d,
    ratings,
    groups,
    notes,
    maximum: Math.max(1, a.votes),
    runs: { ...runs, failed: failures[0]?.total || 0 },
    failures,
    now: new Date().toLocaleString("en-GB", { timeZone: "Africa/Kigali" }),
  });
}

async function handle(req: Request) {
  const url = new URL(req.url);
  const headers = new Headers({
    "cache-control": "private, no-store",
    "content-type": "text/plain; charset=utf-8",
  });
  const respond = (html: string, status = 200) =>
    new Response(html, { status, headers });
  if (url.search === "?health") {
    await sql`SELECT email,prefs,password_hash,expires FROM job_alerts.accounts LIMIT 0`;
    return respond("rwanda-accounts-v1");
  }
  if (url.search === "?approved" && req.method === "GET") {
    const approved = await sql`SELECT title,company,district,url AS source_url,
      deadline::text || 'T23:59:59+02:00' AS deadline,
      (created_at AT TIME ZONE 'Africa/Kigali')::date::text AS added
      FROM job_alerts.submissions WHERE status='Approved' AND url LIKE 'https://%'
      AND deadline >= (now() AT TIME ZONE 'Africa/Kigali')::date ORDER BY id DESC`;
    return Response.json({approved},{headers:{"cache-control":"no-store"}});
  }
  const cookies = req.headers.get("x-rj-cookies") || "";
  const cookie = (key: string) =>
    cookies.match(
      new RegExp(
        "(?:^|; *)__Host-rj-" + key + "=([a-zA-Z0-9_-]{40,48})(?:;|$)",
      ),
    )?.[1];
  const sid = hash(cookie("session") || "");
  if (url.search === "?talent") {
    const reply = (body:unknown, status=200) => Response.json(body,{status,headers:{"cache-control":"private, no-store"}});
    let data;
    if(req.method==="POST"){
      if(req.headers.get("content-type")!=="application/json")return reply({},403);
      const raw=await req.text();
      if(raw.length>65000)return reply({},400);
      try{data=JSON.parse(raw)}catch{return reply({},400)}
      if(data?.action==="readLink"){
        if(typeof data.token!=="string" || !/^[a-f0-9]{64}$/.test(data.token))return reply({},404);
        const [row]=await sql`SELECT shared_cv FROM job_alerts.talent_profiles WHERE link_hash=${hash(data.token)} AND NOT discoverable`;
        return row?.shared_cv?reply({cv:row.shared_cv}):reply({},404);
      }
    }
    if (!cookie("session")) return reply({signedIn:false});
    const [user] = await sql`SELECT a.id,a.email,a.verified,t.profile,t.revision,t.discoverable,t.link_hash IS NOT NULL AS linked,
      EXISTS(SELECT 1 FROM job_alerts.recruiters r WHERE r.owner_id=a.id) AS recruiter
      FROM job_alerts.accounts a LEFT JOIN job_alerts.talent_profiles t ON t.owner_id=a.id
      WHERE a.session_hash=${sid} AND a.expires>now()`;
    if (!user) return reply({signedIn:false});
    if (!user.verified) return reply({signedIn:true,verified:false});
    const admin=adminHashes.has(hash(user.email));
    if (req.method==="GET") return reply({signedIn:true,verified:true,profile:user.profile,revision:user.revision,admin,recruiter:user.recruiter,visibility:user.linked?"link":user.discoverable?"employers":"private"});
    if(!data)return reply({},400);
    if(data.action==="employerStatus"){
      const jobs=await sql`SELECT title,company,deadline::text AS deadline,
        CASE WHEN status IN ('Pending','Approved') AND deadline < (now() AT TIME ZONE 'Africa/Kigali')::date
        THEN 'Closed' ELSE status END AS status FROM job_alerts.submissions
        WHERE owner_id=${user.id} ORDER BY id DESC LIMIT 50`;
      return reply({signedIn:true,verified:true,admin,recruiter:user.recruiter,jobs});
    }
    if(admin && data.action==="employers"){
      const list=await sql`SELECT a.id::text AS id,a.email,string_agg(DISTINCT s.company,', ') AS company,r.owner_id IS NOT NULL AS enabled
        FROM job_alerts.accounts a LEFT JOIN job_alerts.submissions s ON s.owner_id=a.id AND s.status='Approved'
        LEFT JOIN job_alerts.recruiters r ON r.owner_id=a.id
        WHERE (a.verified AND s.id IS NOT NULL) OR r.owner_id IS NOT NULL GROUP BY a.id,a.email,r.owner_id`;
      return reply({list});
    }
    if(admin && data.action==="permission" && typeof data.enabled==="boolean" && /^\d{1,18}$/.test(data.id)){
      if(data.enabled) await sql`WITH granted AS (INSERT INTO job_alerts.recruiters(owner_id) SELECT DISTINCT owner_id FROM job_alerts.submissions WHERE owner_id=${data.id} AND status='Approved' ON CONFLICT DO NOTHING RETURNING owner_id)
        INSERT INTO job_alerts.review_events SELECT ${user.id},'Granted recruiter access',owner_id,now() FROM granted`;
      else await sql`WITH removed AS (DELETE FROM job_alerts.recruiters WHERE owner_id=${data.id} RETURNING owner_id)
        INSERT INTO job_alerts.review_events SELECT ${user.id},'Revoked recruiter access',owner_id,now() FROM removed`;
      return reply({ok:true});
    }
    if(data.action==="compare"){
      if(!user.recruiter)return reply({},403);
      if(!Array.isArray(data.keys)||data.keys.length>3||!data.keys.every((k:unknown)=>typeof k==="string" && /^[a-f0-9-]{36}$/.test(k)))return reply({},400);
      const list=await sql`SELECT revision::text AS key,shared_cv AS cv FROM job_alerts.talent_profiles
        WHERE discoverable AND shared_cv IS NOT NULL AND revision::text=ANY(${data.keys}::text[])
        ORDER BY array_position(${data.keys}::text[],revision::text) LIMIT 3`;
      return reply({list});
    }
    if(data.action==="browse"){
      if(!user.recruiter)return reply({},403);
      const term=(value:unknown)=>typeof value==="string"?value.trim().slice(0,100):"";
      const q=term(data.query),skill=term(data.skill),language=term(data.language),level=term(data.level);
      const offset=Number.isSafeInteger(data.offset)&&data.offset>=0?data.offset:0;
      // Only search the shared snapshot. Match values, never JSON keys or contact fields.
      const list=await sql`SELECT revision::text AS key,shared_cv AS cv, count(*) OVER()::int AS total
        FROM job_alerts.talent_profiles
        WHERE discoverable AND shared_cv IS NOT NULL
          AND (${skill}::text='' OR EXISTS (
            SELECT FROM jsonb_array_elements(shared_cv->'skills') s
            WHERE strpos(lower(s->>'skill'),lower(${skill}))>0))
          AND (${language}::text='' OR EXISTS (
            SELECT FROM jsonb_array_elements(shared_cv->'languages') l
            WHERE lower(l->>'language')=lower(${language})))
          AND (${level}::text='' OR EXISTS (
            SELECT FROM jsonb_array_elements(shared_cv->'education') e
            WHERE e->>'level'=${level}))
          AND (${q}::text='' OR NOT EXISTS (
            SELECT FROM regexp_split_to_table(lower(${q}), '[[:space:]]+') word
            WHERE NOT EXISTS (
              SELECT FROM jsonb_each(shared_cv) section
              CROSS JOIN LATERAL jsonb_array_elements(section.value) entry
              CROSS JOIN LATERAL jsonb_each_text(entry) field
              WHERE field.key NOT IN ('phone','email') AND strpos(lower(field.value),word)>0)))
        ORDER BY updated_at DESC,owner_id LIMIT 11 OFFSET ${offset}`;
      return reply({list:list.slice(0,10).map(({key,cv})=>({key,cv})),more:list.length>10,total:list[0]?.total||0});
    }
    if(data.action==="review" && user.profile)return reply({cv:sharedProfile(user.profile,data),revision:user.revision});
    if(data.action==="visibility" && user.profile && ["private","link","employers"].includes(data.visibility)){
      if(data.revision!==user.revision)return reply({},409);
      const token=data.visibility==="link"?crypto.randomUUID().replaceAll("-","")+crypto.randomUUID().replaceAll("-",""):null;
      const [row]=await sql`UPDATE job_alerts.talent_profiles SET
        shared_cv=${data.visibility==="private"?null:sql.json(sharedProfile(user.profile,data))},
        link_hash=${token?hash(token):null},discoverable=${data.visibility==="employers"},revision=gen_random_uuid()
        WHERE owner_id=${user.id} AND revision::text=${data.revision||""} RETURNING revision`;
      return row?reply({revision:row.revision,token}):reply({},409);
    }
    if (!data || !(data.revision===null || (typeof data.revision==="string" && /^[0-9a-f-]{36}$/.test(data.revision)))) return reply({},400);
    const rev=data.revision;
    if(data.action==="delete" && rev){
      const rows=await sql`DELETE FROM job_alerts.talent_profiles WHERE owner_id=${user.id} AND revision::text=${rev} RETURNING owner_id`;
      return rows.length ? reply({revision:null}) : reply({},409);
    }
    if(data.action!=="save" || !validProfile(data.profile)) return reply({},400);
    const rows=rev
      ? await sql`UPDATE job_alerts.talent_profiles SET shared_cv=NULL,link_hash=NULL,discoverable=false,profile=${sql.json(data.profile)},updated_at=now(),revision=gen_random_uuid()
          WHERE owner_id=${user.id} AND revision::text=${rev} RETURNING revision`
      : await sql`INSERT INTO job_alerts.talent_profiles(owner_id,profile) VALUES(${user.id},${sql.json(data.profile)})
          ON CONFLICT(owner_id) DO NOTHING RETURNING revision`;
    return rows.length ? reply({revision:rows[0].revision}) : reply({},409);
  }
  if (url.search === "?planner") {
    const json = (data:unknown,status=200)=>Response.json(data,{status,headers:{"Cache-Control":"private, no-store"}});
    if (!cookie("session")) return json({signedIn:false});
    const [user]=await sql`SELECT email,verified,planner,prefs FROM job_alerts.accounts WHERE session_hash=${sid} AND expires>now()`;
    if (!user) return json({signedIn:false});
    const admin = user.verified && adminHashes.has(hash(user.email));
    if(req.method==="GET")return json({signedIn:true,verified:user.verified,admin,items:user.planner,prefs:user.prefs});
    if(req.method!=="POST"||!user.verified||req.headers.get("content-type")!=="application/json")return json({},403);
    const raw=await req.text();
    if(raw.length>8192)return json({},400);
    const body=JSON.parse(raw);
    const {key,state,field}=body;
    if(typeof key!=="string"||key.length>3000||!key||!["saved","applied","search"].includes(field)||typeof state!=="boolean")return json({},400);
    const id=field+":"+key;
    const [result]=await sql`UPDATE job_alerts.accounts SET planner=CASE WHEN ${state} THEN planner || jsonb_build_object(${id}::text,true) ELSE planner - ${id}::text END WHERE session_hash=${sid} AND expires>now() AND verified AND (NOT ${state} OR length(planner::text)<200000) RETURNING id`;
    return json({ok:!!result},result?200:409);
  }
  const report = /^\?report=(archive|sources|insights)$/.exec(url.search);
  if (url.search === "?admin" || report) {
    if (req.method !== "GET") return respond("Read only", 405);
    const [owner] =
      await sql`SELECT email FROM job_alerts.accounts WHERE session_hash=${sid} AND expires>now() AND verified`;
    if (!owner || !adminHashes.has(hash(owner.email))) {
      return respond(
        '<!doctype html><html lang="en"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Admin sign in</title><link rel="stylesheet" href="/assets/operations.css"><main><section><h1>Admin access required</h1><p>Sign in with the verified administrator account, then open Admin dashboard from your account page.</p><a href="/alerts?mode=login">Sign in to JobEntra</a></section></main></html>',
        403,
      );
    }
    if(report){
      const [snapshot]=await sql`SELECT payload FROM job_alerts.reports WHERE kind=${report[1]}`;
      if(!snapshot)return respond("Unavailable",503);
      headers.set("content-type","application/json");
      return respond(snapshot.payload);
    }
    return respond(await dashboard());
  }
  if (url.search === "?rating") {
    const response = (body: unknown, status = 200) =>
      Response.json(body, {
        status,
        headers: { "cache-control": "private, no-store" },
      });
    const guest = cookie("guest");
    const browser = guest ? hash(guest) : "";
    if (req.method === "POST") {
      const stars = req.headers.get("x-rj-stars") || "";
      const time = req.headers.get("x-rj-time") || "";
      const bucket = req.headers.get("x-rj-bucket") || "";
      const note = req.headers.get("x-rj-note") || "";
      const signature = req.headers.get("x-rj-proof") || "";
      if (!/^[1-5]$/.test(stars) || note.length > 6500) {
        return response({}, 400);
      }
      if (
        !mailKey || !guest || !/^\d{13}$/.test(time) ||
        Math.abs(Date.now() - Number(time)) > 60000 || !/^\w{64}$/.test(bucket)
      ) return response({}, 403);
      const expected = createHmac("sha256", Buffer.from(mailKey, "hex")).update(
        JSON.stringify(["rating", time, bucket, cookies, stars, note]),
      ).digest("hex");
      if (!equal(signature, expected)) return response({}, 403);
      let feedback;
      try {
        feedback = decodeURIComponent(note).trim();
      } catch {
        return response({}, 400);
      }
      if (feedback.length > 500 || feedback.includes("\0")) {
        return response({}, 400);
      }
      const saved = await sql.begin(async (tx) => {
        await tx`DELETE FROM job_alerts.rating_limits WHERE started<now()-interval '1 hour'`;
        const [allowed] =
          await tx`INSERT INTO job_alerts.rating_limits AS l(bucket,hits) VALUES(${bucket},1)
          ON CONFLICT(bucket) DO UPDATE SET hits=l.hits+1 WHERE l.hits<20 RETURNING hits`;
        if (!allowed) return false;
        const changed =
          await tx`UPDATE job_alerts.accounts SET platform_rating=${
            Number(stars)
          },rating_note=${feedback || null},rated_at=now()
            WHERE session_hash=${sid} AND expires>now() RETURNING id`;
        if (changed.length) {
          await tx`DELETE FROM job_alerts.guest_ratings WHERE browser_hash=${browser}`;
        } else {
          await tx`INSERT INTO job_alerts.guest_ratings(browser_hash,stars,note) VALUES(${browser},${
            Number(stars)
          },${feedback || null})
            ON CONFLICT(browser_hash) DO UPDATE SET stars=excluded.stars,note=excluded.note,rated_at=now()`;
        }
        return true;
      });
      if (!saved) return response({}, 429);
    } else if (req.method !== "GET") return response({}, 405);
    const [summary] =
      await sql`SELECT count(*)::int votes,round(avg(stars),1)::float average FROM job_alerts.ratings`;
    const [account] =
      await sql`SELECT platform_rating AS mine,rating_note AS note FROM job_alerts.accounts WHERE session_hash=${sid} AND expires>now()`;
    const current = account ||
      (await sql`SELECT stars AS mine,note FROM job_alerts.guest_ratings WHERE browser_hash=${browser}`)[
        0
      ];
    return response({
      ...summary,
      mine: current?.mine ?? null,
      note: current?.note || "",
      signedIn: !!account,
    });
  }
  const csrf = cookie("form") || random();
  headers.set("x-rj-form", csrf);
  if (!["GET", "POST"].includes(req.method)) {
    return respond("Invalid method", 405);
  }
  if (Number(req.headers.get("content-length")) > 24000) {
    return respond("Form too large", 400);
  }
  const post = req.method === "POST";
  const form = post ? await req.formData() : new FormData();
  const get = (name: string) => String(form.get(name) || "");
  if (post && !equal(get("csrf"), csrf)) {
    return respond("Reload the page and try again.", 403);
  }
  if (url.searchParams.has("profiles")) {
    const [admin] = await sql`SELECT id,email FROM job_alerts.accounts
      WHERE session_hash=${sid} AND expires>now() AND verified`;
    if (!cookie("session") || !admin || !adminHashes.has(hash(admin.email))) {
      return respond('<p>Verified administrator access required. <a href="/alerts?mode=login">Sign in</a></p>',403);
    }
    const q = get("q").trim().slice(0,100);
    const offset = /^\d{1,8}$/.test(get("offset")) ? Number(get("offset")) : 0;
    const id = get("profile");
    const context = {csrf,q,offset};
    if (id) {
      if (!/^[1-9]\d{0,18}$/.test(id)) return respond("Invalid profile",400);
      const [person] = await sql`WITH viewed AS (
        INSERT INTO job_alerts.profile_views(admin_id,owner_id)
        SELECT ${admin.id},owner_id FROM job_alerts.talent_profiles WHERE owner_id::text=${id}
        RETURNING owner_id)
        SELECT a.email,t.profile,t.profile#>>'{overview,0,name}' AS name,
        to_char(t.updated_at AT TIME ZONE 'Africa/Kigali','YYYY-MM-DD HH24:MI') AS updated,
        CASE WHEN t.discoverable THEN 'Employers' WHEN t.link_hash IS NOT NULL THEN 'Link only' ELSE 'Private' END AS visibility
        FROM viewed JOIN job_alerts.talent_profiles t USING(owner_id) JOIN job_alerts.accounts a ON a.id=t.owner_id`;
      if (!person) return respond("Profile unavailable",400);
      const titles:Record<string,string>={overview:"Overview",experience:"Experience",education:"Education",skills:"Skills",languages:"Languages",certificates:"Certifications",projects:"Projects",awards:"Awards & honors",publications:"Publications & research",memberships:"Professional memberships",volunteering:"Volunteering & leadership",references:"References"};
      const groups=Object.entries(titles)
        .filter(([k])=>k!=="overview" && person.profile[k]?.length)
        .map(([key,title])=>({key,title,entries:person.profile[key]}));
      return respond(render.renderString(view.profiles,{...context,person,groups}));
    }
    const rows=await sql`SELECT t.owner_id::text AS id, a.email, t.profile#>>'{overview,0,name}' AS name,
      t.profile#>>'{overview,0,headline}' AS headline, count(*) OVER()::int AS total,
      to_char(t.updated_at AT TIME ZONE 'Africa/Kigali','YYYY-MM-DD HH24:MI') AS updated,
      CASE WHEN t.discoverable THEN 'Employers' WHEN t.link_hash IS NOT NULL THEN 'Link only' ELSE 'Private' END AS visibility
      FROM job_alerts.talent_profiles t JOIN job_alerts.accounts a ON t.owner_id=a.id
      WHERE strpos(lower(concat_ws(' ',a.email,t.profile#>>'{overview,0,name}',t.profile#>>'{overview,0,email}',
        t.profile#>>'{overview,0,headline}',t.profile->>'skills')),lower(${q}))>0
      ORDER BY t.updated_at DESC,t.owner_id LIMIT 20 OFFSET ${offset}`;
    return respond(render.renderString(view.profiles,{...context,rows,total:rows[0]?.total||0}));
  }
  const action = get("action");
  const email = get("email").toLowerCase().trim();
  const stop = url.searchParams.get("unsubscribe");
  const [worker] =
    await sql`SELECT gmail_ok>now()-interval '90 minutes' AS ready FROM job_alerts.worker WHERE singleton`;
  const ready = !!mailKey || !!worker?.ready;
  let submissions:unknown[]=[], reviews:unknown[]=[];
  let account: any = null;
  function page(message = "", results: any = null, status = 200) {
    return respond(
      render.renderString(view.html, {
        csrf,
        account,
        employerTools:true,submissions,reviews,employerOpen:url.searchParams.has("employers"),reviewOpen:url.searchParams.has("reviews"),
        isAdmin: account?.verified && adminHashes.has(hash(account.email)),
        email,
        results,
        message,
        stop: !!stop,
        types: view.types,
        districts: view.districts,
        ready,
        queued: true,
        resetting: action === "reset" || get("purpose") === "reset",
        check: ready && ["request", "reset", "verify"].includes(action),
        login: action === "login" || url.searchParams.get("mode") === "login",
        saved: url.searchParams.has("saved"),
      }),
      status,
    );
  }
  function redirect(session?: string) {
    headers.set("x-rj-redirect", "1");
    if (session) headers.set("x-rj-session", session);
    if (action === "save") headers.set("x-saved", "1");
    return respond("", 200);
  }
  if (stop) {
    if (action === "stop") {
      await sql`UPDATE job_alerts.accounts SET enabled=false WHERE stop_key=${stop}`;
      return respond("Alerts stopped. You can close this page.");
    }
    return page();
  }
  if (ready && ["request", "reset", "verify"].includes(action)) {
    const reset = action === "reset" ||
      (action === "verify" && get("purpose") === "reset");
    const binding = reset ? "reset" : sid;
    const invalid = () =>
      page("Invalid or expired code. Request another code if needed.");
    if (action !== "verify") {
      const [queued] =
        await sql`INSERT INTO job_alerts.mail_codes(account,binding)
        SELECT id,${binding} FROM job_alerts.accounts WHERE email=${email}
        AND (${reset} OR (session_hash=${sid} AND expires>now()))
        ON CONFLICT(account) DO UPDATE SET binding=excluded.binding,requested=now(),issued=NULL,digest=NULL,attempts=0
        WHERE coalesce(job_alerts.mail_codes.issued,job_alerts.mail_codes.requested)<now()-interval '15 minutes' RETURNING account`;
      if (queued && mailKey) {
        const task = deliverCode(queued.account, binding).catch(() =>
          console.warn("Account email deferred")
        );
        const runtime = (globalThis as any).EdgeRuntime;
        if (runtime) runtime.waitUntil(task);
        else await task;
      }
      return page();
    }
    const pass = get("password");
    if (
      reset &&
      (pass.length < 12 || pass.length > 128 ||
        pass !== get("confirm_password"))
    ) {
      return page("Enter matching passwords of 12 to 128 characters.");
    }
    const token = random();
    const success = await sql.begin(async (tx) => {
      const [row] =
        await tx`UPDATE job_alerts.mail_codes c SET attempts=attempts+1
        FROM job_alerts.accounts a WHERE a.id=c.account AND a.email=${email}
        AND c.binding=${binding} AND c.issued>now()-interval '15 minutes' AND c.attempts<5
        RETURNING c.account,c.digest`;
      if (
        !row ||
        !equal(row.digest, hash(binding + get("code").trim().toUpperCase()))
      ) return false;
      const changes = reset
        ? sql`password_hash=${await password(
          pass,
          random().slice(0, 16),
        )},enabled=false,
        push_sub=NULL,tg_chat=NULL,tg_code=NULL,stop_key=${random()},`
        : sql``;
      const updated =
        await tx`UPDATE job_alerts.accounts SET ${changes} verified=true,session_hash=${
          hash(token)
        },
        expires=now()+interval '30 days',failures=0,retry_after=NULL WHERE id=${row.account}
        AND (${reset} OR (session_hash=${sid} AND expires>now())) RETURNING id`;
      if (!updated.length) return false;
      await tx`DELETE FROM job_alerts.mail_codes WHERE account=${row.account}`;
      return true;
    });
    return success ? redirect(token) : invalid();
  }
  if (action === "login" || action === "signup") {
    const pass = get("password");
    if (
      email.length > 254 ||
      !/^[-a-z0-9._%+]+@[a-z0-9.-]+\.[a-z]{2,63}$/.test(email) ||
      pass.length < 12 || pass.length > 128
    ) {
      return page(
        "Enter a valid email and a password of 12 to 128 characters.",
      );
    }
    const token = random();
    const session = hash(token);
    if (action === "signup") {
      if (pass !== get("confirm_password")) {
        return page("Passwords must match.");
      }
      const pw = await password(pass, random().slice(0, 16));
      const created =
        await sql`INSERT INTO job_alerts.accounts(email,password_hash,session_hash,expires,stop_key,verified)
 VALUES(${email},${pw},${session},now()+interval '30 days',${random()},false) ON CONFLICT(email) DO NOTHING RETURNING id`;
      return created.length
        ? redirect(token)
        : page("Account already registered. Choose Sign in.");
    }
    const success = await sql.begin(async (tx) => {
      const [user] =
        await tx`SELECT id,password_hash,retry_after>now() AS locked FROM job_alerts.accounts WHERE email=${email} FOR UPDATE`;
      if (
        !user || user.locked ||
        !user.password_hash?.startsWith("scrypt:32768:8:1$")
      ) return false;
      const candidate = await password(pass, user.password_hash.split("$")[1]);
      if (!equal(candidate, user.password_hash)) {
        await tx`UPDATE job_alerts.accounts SET failures=(failures+1)%5,retry_after=CASE WHEN failures>=4 THEN now()+interval '15 minutes' END WHERE id=${user.id}`;
        return false;
      }
      await tx`UPDATE job_alerts.accounts SET failures=0,retry_after=NULL,session_hash=${session},expires=now()+interval '30 days' WHERE id=${user.id}`;
      return true;
    });
    return success ? redirect(token) : page(
      "We could not sign you in. Check your JobEntra email and password. If you haven’t registered here, choose Create account. After five failed attempts, wait 15 minutes.",
    );
  }
  if (!cookie("session")) return post ? respond("Sign in again.", 403) : page();
  const [a] =
    await sql`SELECT id,email,prefs,enabled,verified,since,stop_key,push_sub IS NOT NULL AS push_on,tg_chat IS NOT NULL AS tg_on,
 CASE WHEN tg_until>now() THEN tg_code END AS pairing,
 (SELECT push_public FROM job_alerts.worker WHERE singleton) AS push_public,
 (SELECT bot_name FROM job_alerts.worker WHERE singleton) AS bot
 FROM job_alerts.accounts WHERE session_hash=${sid} AND expires>now()`;
  if (!a) return post ? respond("Sign in again.", 403) : page();
  account = a;
  const canReview=a.verified && adminHashes.has(hash(a.email));
  const mine=async()=>await sql`SELECT id,title,status FROM job_alerts.submissions WHERE owner_id=${a.id} ORDER BY id DESC LIMIT 50`;
  const queue=async()=>canReview?await sql`SELECT id,owner_id=${a.id} AS own,title,company,district,url,deadline::text AS closes,status FROM job_alerts.submissions WHERE status IN ('Pending','Approved') AND deadline>=(now() at time zone 'Africa/Kigali')::date ORDER BY (status='Pending') DESC,id DESC`:[];
  if(!post && a.verified){
    submissions=await mine();
    reviews=await queue();
  }
  if(post&&a.verified&&action.endsWith('_job')){
    if(action==='submit_job'){
      const company=get("company").trim(),title=get("title").trim(),district=get("district"),link=get("listing_url").trim(),deadline=get("deadline");
      let dest:URL;
      try{dest=new URL(link)}catch{return respond("Invalid link",400)}
      const today=new Date(Date.now()+7200000).toISOString().slice(0,10);
      if(get("authorised")!=="yes"||!company||company.length>120||!title||title.length>180||![...view.districts,"Rwanda"].includes(district)||dest.protocol!=="https:"||dest.username||dest.password||!dest.hostname.includes(".")||link.length>500||!/^\d{4}-\d{2}-\d{2}$/.test(deadline)||!Number.isFinite(Date.parse(deadline))||new Date(deadline).toISOString().slice(0,10)!==deadline||deadline<today||Date.parse(deadline)>Date.now()+366*86400000)return respond("Check the employer, HTTPS link and deadline within one year.",400);
      const [created]=await sql`INSERT INTO job_alerts.submissions(owner_id,company,title,district,url,deadline) SELECT ${a.id},${company},${title},${district},${dest.href},${deadline}::date WHERE (SELECT count(*) FROM job_alerts.submissions WHERE owner_id=${a.id} AND created_at>now()-interval '1 day')<10 ON CONFLICT DO NOTHING RETURNING id`;
      if(!created)return respond("Already submitted or daily limit reached.",409);
    }else{
      const id=get("submission_id");
      if(!/^\d{1,18}$/.test(id))return respond("Invalid submission",400);
      if(action==="withdraw_job")await sql`UPDATE job_alerts.submissions SET status='Withdrawn' WHERE id=${id} AND owner_id=${a.id} AND status IN ('Approved','Pending')`;
      else if(canReview&&action==="approve_job"){
        const changed=await sql`WITH approved AS (UPDATE job_alerts.submissions SET status='Approved' WHERE id=${id} AND status='Pending' AND owner_id<>${a.id}
          AND deadline >= (now() AT TIME ZONE 'Africa/Kigali')::date RETURNING id)
          INSERT INTO job_alerts.review_events SELECT ${a.id},'Approved vacancy',id,now() FROM approved RETURNING subject_id`;
        if(!changed.length){
          submissions=await mine();
          reviews=await queue();
          return page("Approval failed. Another administrator must approve your own vacancy. Otherwise check whether the listing has closed or already been reviewed.");
        }
      }
      else if(canReview&&action==="decline_job")await sql`WITH declined AS (UPDATE job_alerts.submissions SET status='Declined' WHERE id=${id} AND status IN ('Pending','Approved') RETURNING id)
        INSERT INTO job_alerts.review_events SELECT ${a.id},'Declined or removed vacancy',id,now() FROM declined`;
      else return respond("Restricted",403);
    }
    return redirect();
  }

  if (!post) return page("", a.prefs ? await inbox(a).catch(() => null) : null);
  const valid = sql`WHERE session_hash=${sid} AND expires>now()`;
  if (action === "save") {
    const prefs = preferences(form);
    if (!prefs) {
      return page(
        "Choose at least one listing type and up to 12 short phrases per field.",
      );
    }
    const version = a.enabled ? a.stop_key : random();
    await sql`UPDATE job_alerts.accounts SET prefs=${
      sql.json(prefs)
    },since=now(),enabled=verified,stop_key=${version} ${valid}`;
    if (a.verified && mailKey) {
      const task = deliverMatches(a.id, version).catch(() =>
        console.warn("Job matches deferred")
      );
      const runtime = (globalThis as any).EdgeRuntime;
      if (runtime) runtime.waitUntil(task);
      else await task;
    }
  } else if (action === "logout") {
    await sql`UPDATE job_alerts.accounts SET session_hash=NULL ${valid}`;
    return redirect("clear");
  } else if (action === "delete" && get("confirm") === "yes") {
    await sql.begin(async (tx) => {
      const deleted =
        await tx`DELETE FROM job_alerts.accounts WHERE session_hash=${sid} AND expires>now() RETURNING id`;
      if (deleted.length) {
        await tx`DELETE FROM job_alerts.codes WHERE address_hash=${
          hash(a.email)
        }`;
      }
    });
    return redirect("clear");
  } else if (action === "push" && a.prefs && a.push_public) {
    const sub = JSON.parse(get("subscription"));
    if (!validPush(sub)) return respond("Invalid subscription", 400);
    await sql`UPDATE job_alerts.accounts SET push_sub=${
      sql.json({ endpoint: sub.endpoint, keys: sub.keys })
    },push_since=now() ${valid}`;
  } else if (action === "unpush") {
    await sql`UPDATE job_alerts.accounts SET push_sub=NULL ${valid}`;
  } else if (action === "pair" && a.prefs && a.bot) {
    await sql`UPDATE job_alerts.accounts SET tg_code=${random()},tg_until=now()+interval '2 hours' ${valid}`;
  } else if (action === "unpair") {
    await sql`UPDATE job_alerts.accounts SET tg_code=NULL,tg_chat=NULL ${valid}`;
  } else if (action === "pause") {
    await sql`UPDATE job_alerts.accounts SET enabled=false ${valid}`;
  } else return respond("Invalid action", 400);
  return redirect();
}
Deno.serve(async (req) => {
  try {
    return await handle(req);
  } catch {
    return new Response("Account service temporarily unavailable.", {
      status: 503,
      headers: { "cache-control": "no-store" },
    });
  }
});
