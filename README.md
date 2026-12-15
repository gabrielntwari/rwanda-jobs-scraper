# Rwanda Jobs

[Find jobs](https://rwanda-jobs-scraper.onrender.com/) · [Market Insights](https://rwanda-jobs-scraper.onrender.com/insights) · [Collection runs](https://github.com/gabrielntwari/rwanda-jobs-scraper/actions/workflows/scrape_jobs.yml)

Search current opportunities in Rwanda or explore the history of listings collected across job boards. The dashboard includes tenders and public notices, so a listing count cannot be interpreted as a count of vacancies.

[![Market Insights showing coverage, application windows and posting patterns](docs/market-insights.png)](https://rwanda-jobs-scraper.onrender.com/insights)

*Dashboard snapshot. Live figures change as records arrive and duplicate copies are grouped.*

## What the views measure

- **Find Jobs** filters active listings by deadline. For missing deadlines it uses a calendar month from posting or first collection in Kigali time. V2 keeps older, closed and inactive listings in Archive. Confirm availability with the publisher.
- **Market Insights** includes expired, inactive and undated records. The history chart groups by collection date. The application window uses valid posting and deadline pairs. Each chart can therefore cover a different subset.
- **Archive** is a placeholder.

## How collection works

```mermaid
flowchart LR
    A[GitHub Actions] --> B[Source scrapers]
    B --> C[Normalize fields]
    C --> D[(PostgreSQL)]
    D --> E[Duplicate review]
    D --> F[Dash and Plotly]
```

The [runner](run_all_5_scrapers.py) supports JobInRwanda, New Times, Great Rwanda Jobs, Mucuruzi, MIFOTRA, JobsKazi, UNJobs, ImpactPool, JobNziza and JobWebRwanda. Source availability varies. New Times can supply dated titles and employers through its sitemap even when descriptions are unavailable.

The [workflow](.github/workflows/scrape_jobs.yml) is scheduled every three hours at minute 47 UTC. A manual run with `pair_only` selected collects JobInRwanda and New Times. Both modes retain previous records. Successful inserts can persist when another source fails. Compare the per-source summary with the final totals.

## Local setup

Use Python 3.11 and an isolated environment. Set `DATABASE_URL` outside version control. The dashboard expects an existing PostgreSQL `jobs` table. Collection also needs `scraper_runs`. See [database operations](db_adapter.py) and [dashboard queries](multi_page_dashboard.py) for required columns. An empty database requires schema setup first.

```bash
python -m pip install -r requirements_render.txt
python multi_page_dashboard.py
```

Open [localhost:8050](http://localhost:8050). Keep the assets folder beside the dashboard script.

### Test and collect

```bash
python -m pip install -r requirements.txt
python -m unittest test_dashboard test_scrapers
```

To write to a prepared development database, verify the connection target and run `python run_all_5_scrapers.py`. The runner inserts records and reports potential duplicates. Use a backup before running against important data.

## Credits

[Gabriel Ntwari](https://github.com/gabrielntwari) · MIT License · [Bundled Font Awesome license](assets/LICENSE.txt)

For issues, include the source, date and relevant error with credentials removed.

## Employer feeds and source monitoring

[Source coverage](https://rwanda-jobs-scraper.onrender.com/sources) separates the latest logged collection from a dated directory survey. A failed check can coexist with previously imported jobs. Counts are advertised listings, not people hired. Multi-country listings can include Rwanda as one eligible location.

- [Directory](registry/README.md) lists provenance. Discovery runs daily at 01:20 UTC in four batches, then checks the first potential career link per site, limiting repeated requests to shared hosts. Public HTTPS requests validate DNS and certificates, respect robots rules and allow limited same-site redirects between HTTPS pages. Results go to Actions artifacts for review. The checked-in dashboard snapshot is updated separately.
- [Reviewed feeds](registry/feeds.csv) run every three hours for portals and every six hours for employers. Some rows are monitoring checks for job markup that may require a site-specific parser. A workflow can succeed with source warnings. Check the individual results.
- Run `python collect.py` for a network check without database writes. Use `python collect.py --save` with the appropriate database only after testing. This workflow leaves the existing scraper schedule unchanged. The database also needs the existing `job_sources` table.
- Run `python -m unittest test_dashboard test_scrapers test_collect` for offline tests. Add new parsers with saved examples for positive, empty, and inaccessible pages. Never treat an unreadable page as an empty list.

The importer processes employer feeds before portals and suppresses identical title and employer pairs from a portal in the same batch. It checks exact links and dated matches against active records. Matching remains approximate. Listings may be repeated across websites and the legacy cleanup job may retain a different copy. Listings without dates need verification with the employer.

### Coverage and data quality

The weekly Saturday survey checks candidate career links, portal leads and prior failures without database credentials. The Sources page shows a reviewed snapshot separately from actual feed results. To refresh it, download all four JSONL artifacts from the same survey run and run `python survey_summary.py survey-*.jsonl > snapshot.csv`. Review the result before replacing `registry/survey.csv` and updating the date. A possible link is neither a verified vacancy nor a working feed.

Market Insights uses the full stored history. The dashboard standardizes known employer, education, sector and place aliases, removes redundant employer suffixes from titles and groups duplicate listings for display. The original rows remain available. Listing type is estimated from title, sector and contract clues. Ambiguous listings can appear under Other / review.

### Collection schedule

All times use UTC. GitHub Actions may delay scheduled runs.

- Registry portals start at 00:17 and the original portals at 00:47, repeating every three hours.
- Employer feeds start at 01:40, 07:40, 13:40 and 19:40.
- The last completed or failed run determines retry eligibility. Failed sources move to the 05:17 and 17:17 retry runs for original portals or 05:40 and 17:40 for registry feeds. A successful check, including zero matches, restores the normal schedule. Manual runs bypass this filter.
- Full homepage discovery starts daily at 01:20. The daily 03:20 employer page check and supplemental Saturday survey use no database credentials.
- Both collectors run a read-only audit of stored listings after each batch, including partial failures. See the Actions log for duplicate, missing field, link and date warnings. Counts include historical records and can overlap. Original rows remain available for market analysis.

### Job alerts

Open [/alerts](https://rwanda-jobs-scraper.onrender.com/alerts) to create an account with email and password. Preferences can be saved before mail setup. Verify your address by code, then save to activate alerts. Each populated filter must match, with comma-separated alternatives in each filter. The account page supports pausing, editing and permanent deletion. Unsubscribe links require confirmation.

#### Gmail without a domain

1. Sign in to [Google Apps Script](https://script.google.com/home/projects/create) with the Gmail account that will send job emails. A dedicated account is recommended because recipients see its address. Replace the sample code with [Gmail.gs](integrations/Gmail.gs) and save.
2. Select **Deploy → New deployment → Web app**. Set **Execute as** to **Me** and **Who has access** to **Anyone**. Deploy, authorize sending and copy the web app URL ending in `/exec`. Only signed requests can send mail. If your organization disallows anonymous web apps, this method cannot be used there.
3. In the editor select **setup** and click **Run**. Accept the permission prompts. Open **Project Settings → Script properties** and copy the entire **GMAIL_RELAY** value. If it begins with `PASTE_DEPLOYED_WEB_APP_URL`, replace only that placeholder with the copied web app URL, retaining the # and key. Keep the script private and never share this secret in chat or commit it.
4. Add **GMAIL_RELAY** as a single secret in [GitHub Actions](https://github.com/gabrielntwari/rwanda-jobs-scraper/settings/secrets/actions) and as an environment variable on the [Render](https://dashboard.render.com/) web service. Redeploy Render and run [Verified job alerts](https://github.com/gabrielntwari/rwanda-jobs-scraper/actions/workflows/alerts.yml). Gmail takes precedence over Resend.
5. Sign in to RwandaJobs and select **Verify my email**. Enter the code from your inbox and save your preferences to enable new matches. Google Apps Script [recipient quotas](https://developers.google.com/apps-script/guides/services/quotas) apply to codes and alerts. This setup is best for small volumes.

#### Resend with a domain

1. Verify a sending domain in Resend and create a sending-only API key.
2. Set `RESEND_API_KEY` and `ALERT_FROM` (e.g. `RwandaJobs <alerts@your-verified-domain.example>`) in **both** Render Environment and GitHub Actions repository secrets. Use separate keys for each service if desired. Both need the same existing PostgreSQL database via `DATABASE_URL`.
3. Run **Verified job alerts** in GitHub Actions. This initializes a private schema and publishes the worker configuration status. Keep the schema out of public database APIs. Reload the service with the new environment. Only email verification and delivery require both services.
4. Verify delivery to a mailbox you control and check the unsubscribe confirmation. The scheduled worker runs after both collectors and hourly for retries. It sends at most one digest per subscriber every 24 hours with ten links and access to the full list. The worker limits digests to 80 active recipients per rolling 24 hours. Provider quotas still apply to verification and digest traffic. It never emails older listings collected before preferences were saved. The delivery table stores fingerprints to suppress repeats. The worker logs counts, never recipient lists.

When changing the deployment domain, update `BASE` in alerts.py. Use HTTPS for secure cookies. Never put email keys in the repository. Only set `ALERT_TEST_DB` to a fresh disposable database, never production.

### Browser and Telegram notifications

Run Verified job alerts after deploying to initialize the private Web Push key pair. Only the public application key is exposed to signed-in users. Save preferences and choose **Enable browser alerts** on a supported HTTPS browser. One device per account can subscribe. The browser displays the number of new matches and opens the account inbox on click. Disable alerts before switching devices. iOS requires adding the page to the Home Screen.

For Telegram create a dedicated bot with @BotFather, store its token as the GitHub Actions secret TELEGRAM_BOT_TOKEN and run Verified job alerts. Do not configure a webhook. The worker polls private /start and /stop messages after collection and hourly. Use Connect Telegram on the account page, open the one-time link and press Start. The private link expires after two hours. Disconnect from the website or send /stop. Browser and Telegram delivery operate independently of email.
