# RwandaJobs V2

Production runs at https://rwandajobs.pages.dev on Cloudflare Pages. Use branch `v2`, root `v2`, Node 24, command `npm run edge && cp worker.js out/_worker.js` and output `out`. Disable preview builds for public-feeds to conserve free builds. GitHub Actions reads Supabase after collections and hourly, publishing only public JSON. Pages caches responses for five minutes.

## Account deployment

Run Deploy private accounts on main with a temporary SUPABASE_ACCESS_TOKEN repository secret and the existing DATABASE_URL secret. Keep main and v2 aligned before running. The workflow checks database access and both forms before updating the Pages proxy. Remove the token and revoke it after verification. No database secrets belong in Pages. Run `node --test supabase/proxy.test.mjs` from the repository root to check cookie handling.

Keep V1 running until /alerts on Pages serves the form without redirecting and an existing user can sign in and save preferences. Users need to sign in again and enable browser notifications on the new origin. Email verification is disabled in this release. V1 remains separate on Render.

## Classification and duplicates
Industry describes the employer. Job function describes the role. Both are derived in quality.py before display and filtering. Unclassified fields lack a matching rule. Original source labels remain in storage.

The public feed groups matching employers and titles across boards when locations agree or one is unspecified. Deadlines may differ by one day. Undated matches require additional evidence such as similar posting dates and a specific title. The best populated active record wins, with description length and direct sourcing as tie breakers. A direct deadline takes priority. Otherwise the earliest deadline is shown, with a warning for conflicting dates. Original rows stay in the database for review.
