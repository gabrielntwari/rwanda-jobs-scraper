# RwandaJobs V2
V1 remains at /. V2 lives at /v2/ on Render. It uses the same read-only listing view, plus the existing /alerts account and notification service. Browser storage holds public snapshots only. The snapshot time reports API generation, not a scrape time. Market insights include closed listings and count distinct listings after consolidation. Collection dates use Kigali time.

Use Node 24 and npm ci in v2. Run sh publish.sh to regenerate the Render static bundle and include dist in the commit. For local testing start python test_v2.py at the repo root and run npm test in v2 with Chromium installed. Set CHROME for other browser paths.

## Cloudflare Workers

Connect the existing GitHub repository in Workers & Pages. Select branch `v2`, root directory `v2`, and Worker name `rwandajobs-v2`. Leave the build command empty and set the deploy command to `npx wrangler deploy`. Wrangler runs `npm run edge` automatically. Select Node 24 if needed. After deployment check Find Jobs, Archive, Sources and Market insights on the assigned workers.dev URL. Verify the alerts link opens the original account service.

For a separate copy use [Deploy to Cloudflare](https://deploy.workers.cloudflare.com/?url=https://github.com/gabrielntwari/rwanda-jobs-scraper/tree/v2/v2). This creates a new repository and future changes to the original repository will not sync automatically.

Use the free plan with no paid add-ons. This serves static files at the root and caches the four public JSON feeds for five minutes. The first request on a cache miss may wait for Render. No database credentials belong in this project. Authentication and push permissions remain on the original origin. No changes to the database or scheduled collectors are required.

## Classification and duplicates
Industry describes the employer. Job function describes the role. Both are derived in quality.py before display and filtering. Unclassified fields lack a matching rule. Original source labels remain in storage.

The public feed groups matching employers and titles across boards when locations agree or one is unspecified. Deadlines may differ by one day. Undated matches require additional evidence such as similar posting dates and a specific title. The best populated active record wins, with description length and direct sourcing as tie breakers. A direct deadline takes priority. Otherwise the earliest deadline is shown, with a warning for conflicting dates. Original rows stay in the database for review.
