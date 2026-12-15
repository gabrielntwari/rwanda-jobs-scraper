# RwandaJobs V2
V1 remains at /. V2 lives at /v2/ on Render. It uses the same read-only listing view, plus the existing /alerts account and notification service. Browser storage holds public snapshots only. The snapshot time reports API generation, not a scrape time. Market insights include closed listings and count distinct listings after consolidation. Collection dates use Kigali time.

Use Node 24 and npm ci in v2. Run sh publish.sh to regenerate the Render static bundle and include dist in the commit. For local testing start python test_v2.py at the repo root and run npm test in v2 with Chromium installed. Set CHROME for other browser paths.

For an independent free Workers deployment use v2 as root, npm run edge as build command and npx wrangler deploy as deploy command. Use the free plan with no paid add-ons. This serves static files at the root and caches the four public JSON feeds for five minutes. The first request on a cache miss may wait for Render. No database credentials belong in this project. Authentication and push permissions remain on the original origin. No changes to the database or scheduled collectors are required.

## Classification and duplicates
Industry describes the employer. Job function describes the role. Both are derived in quality.py before display and filtering. Unclassified fields lack a matching rule. Original source labels remain in storage.

The public feed groups matching employers and titles across boards when locations agree or one is unspecified. Deadlines may differ by one day. Undated matches require additional evidence such as similar posting dates and a specific title. The best populated active record wins, with description length and direct sourcing as tie breakers. A direct deadline takes priority. Otherwise the earliest deadline is shown, with a warning for conflicting dates. Original rows stay in the database for review.
