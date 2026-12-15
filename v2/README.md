# RwandaJobs V2
V1 remains at /. V2 lives at /v2/ on Render. It uses the same read-only listing view, plus the existing /alerts account and notification service. Browser storage holds public snapshots only. The snapshot time reports API generation, not a scrape time. Market insights include closed listings and count distinct listings after consolidation. Collection dates use Kigali time.

Use Node 24 and npm ci in v2. Run sh publish.sh to regenerate the Render static bundle and include dist in the commit. For local testing start python test_v2.py at the repo root and run npm test in v2 with Chromium installed. Set CHROME for other browser paths.

For an independent free Workers deployment use v2 as root, npm run edge as build command and npx wrangler deploy as deploy command. Use the free plan with no paid add-ons. This serves static files at the root and caches the three public JSON feeds for five minutes. The first request on a cache miss may wait for Render. No database credentials belong in this project. Authentication and push permissions remain on the original origin. No changes to the database or scheduled collectors are required.
