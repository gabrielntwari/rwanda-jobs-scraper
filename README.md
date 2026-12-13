# Rwanda Jobs

[Find jobs](https://rwanda-jobs-scraper.onrender.com/) · [Market Insights](https://rwanda-jobs-scraper.onrender.com/insights) · [Collection runs](https://github.com/gabrielntwari/rwanda-jobs-scraper/actions/workflows/scrape_jobs.yml)

Search current opportunities in Rwanda or explore the history of listings collected across job boards. The dashboard includes tenders and public notices, so a listing count cannot be interpreted as a count of vacancies.

[![Market Insights showing coverage, application windows and posting patterns](docs/market-insights.png)](https://rwanda-jobs-scraper.onrender.com/insights)

*Dashboard snapshot. Live figures change as records arrive and duplicates are removed.*

## What the views measure

- **Find Jobs** filters active listings by deadline. For missing deadlines it uses a 30-day window based on posting or collection date. Confirm availability with the publisher.
- **Market Insights** includes expired, inactive and undated records. The history chart groups by collection date. The application window uses valid posting and deadline pairs. Each chart can therefore cover a different subset.
- **Archive** is a placeholder.

## How collection works

```mermaid
flowchart LR
    A[GitHub Actions] --> B[Source scrapers]
    B --> C[Normalize fields]
    C --> D[(PostgreSQL)]
    D --> E[Duplicate cleanup]
    D --> F[Dash and Plotly]
```

The [runner](run_all_5_scrapers.py) supports JobInRwanda, New Times, Great Rwanda Jobs, Mucuruzi, MIFOTRA, JobsKazi, UNJobs, ImpactPool, JobNziza and JobWebRwanda. Source availability varies. New Times can supply dated titles and employers through its sitemap even when descriptions are unavailable.

The [workflow](.github/workflows/scrape_jobs.yml) is scheduled daily at 03:00 UTC (05:00 in Kigali). A manual run with `pair_only` selected collects JobInRwanda and New Times. Both modes run database-wide duplicate cleanup. Successful inserts can persist when another source fails. Compare the per-source summary with the final totals.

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

To write to a prepared development database, verify the connection target and run `python run_all_5_scrapers.py`. The runner inserts records and deletes matching duplicates. Use a backup before running against important data.

## Credits

[Gabriel Ntwari](https://github.com/gabrielntwari) · MIT License · [Bundled Font Awesome license](assets/LICENSE.txt)

For issues, include the source, date and relevant error with credentials removed.
