"""
Rwanda Jobs - Master Scraper Runner with Source History
============================================================
Runs all 10 scrapers and automatically removes duplicate jobs.

Features:
- Runs all scrapers in sequence
- Saves results to database
- Preserves original listings for reversible matching
- Shows summary statistics

Usage:
    set DATABASE_URL=postgresql://...
    python run_all_5_scrapers.py
"""

import os
import sys
import time
from datetime import datetime
import psycopg2
import pandas as pd

# Add scrapers directory to path (must happen BEFORE importing schema/scrapers)
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), 'scrapers'))

from schema import enforce

from jobinrwanda_scraper import JobScraper
from newtimesjobs_scraper import NewTimesScraper
from greatrwandajobs_scraper import GreatRwandaJobsScraper
from mucuruzi_scraper import MucuruziScraper
from mifotra_scraper import MifotraScraper
from jobskazi_scraper import JobScraper as JobsKaziScraper
from unjobs_scraper import JobScraper as UNJobsScraper
from impactpool_scraper import JobScraper as ImpactPoolScraper
from jobnziza_scraper import JobScraper as JobNzizaScraper
from jobwebrwanda_scraper import JobWebRwandaScraper
from db_adapter import save_scraper_output


def active_records(database_url):
    """Count stored records. Consolidation is reversible in the dashboard."""
    from contextlib import closing
    with closing(psycopg2.connect(database_url)) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM jobs WHERE is_active = true")
        return cur.fetchone()[0]


def main():
    print("\n" + "="*70)
    print("[RW] RWANDA JOBS - COMPLETE SCRAPING PIPELINE")
    print("="*70)
    print(f"Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)
    
    # Check database URL
    database_url = os.getenv('DATABASE_URL')
    if not database_url:
        print("\n[ERROR] DATABASE_URL environment variable not set!")
        print("Run: set DATABASE_URL=postgresql://...")
        sys.exit(1)   # fail the GitHub Action visibly instead of reporting success
    
    scrapers = [
        ("JobInRwanda",     JobScraper),
        ("NewTimes",        NewTimesScraper),
        ("GreatRwandaJobs", lambda: GreatRwandaJobsScraper(max_pages=40)),  # cap: site has ~36k jobs
        ("Mucuruzi",        MucuruziScraper),
        ("MIFOTRA",         MifotraScraper),
        ("JobsKazi",        JobsKaziScraper),
        ("UNJobs",          UNJobsScraper),
        ("ImpactPool",      ImpactPoolScraper),
        ("JobNziza",        JobNzizaScraper),
        ("JobWebRwanda",    JobWebRwandaScraper),
    ]
    
    if os.getenv("MIFOTRA_ONLY") == "true":
        scrapers = [("MIFOTRA", MifotraScraper)]
    elif os.getenv("JOBSKAZI_ONLY") == "true":
        scrapers = [("JobsKazi", JobsKaziScraper)]
    elif os.getenv("JOBNZIZA_ONLY") == "true":
        scrapers = [("JobNziza", JobNzizaScraper)]
    elif os.getenv("RUN_PAIR") == "true":
        scrapers = [(name, cls) for name, cls in scrapers if name in {"JobInRwanda", "NewTimes"}]

    from collection_checks import due, failed_sources, record_result
    batch = os.getenv('COLLECTION_BATCH', 'all')
    failed = failed_sources() if batch != 'all' else set()
    scrapers = [(name, cls) for name, cls in scrapers
                if due(name.lower(), 'Portal', batch, failed)]
    if not scrapers:
        print('No sources due')
        return
    results = {}
    total_found = 0
    total_new = 0
    total_skipped = 0
    
    # Run each scraper
    for i, (name, ScraperClass) in enumerate(scrapers, 1):
        print(f"\n{'='*70}")
        print(f"STEP {i}/{len(scrapers)}: Scraping {name}")
        print("="*70)
        
        try:
            start_time = time.time()
            
            # Create scraper and run
            scraper = ScraperClass()
            result = scraper.scrape()

            # Most scrapers return a DataFrame already; JobWebRwanda returns
            # a list of dicts (its own schema, not run through schema.enforce()).
            # Normalize either shape into a DataFrame before saving.
            if isinstance(result, pd.DataFrame):
                df = result
            else:
                df = pd.DataFrame(result)
                if not df.empty:
                    df = enforce(df)

            # Save to database
            if not df.empty:
                stats = save_scraper_output(df, source=name.lower().replace(' ', ''))
                results[name] = stats
                total_found += stats.get('found', 0)
                total_new += stats.get('new', 0)
                total_skipped += stats.get('skipped', 0)
                
                elapsed = time.time() - start_time
                print(f"[OK] {name}: {stats['found']} found, {stats['new']} new, {stats['skipped']} duplicates ({elapsed:.1f}s)")
            else:
                record_result(name.lower())
                print(f"[WARN]  {name}: No jobs found")
                results[name] = {'found': 0, 'new': 0, 'skipped': 0}
                
        except Exception as e:
            try:
                record_result(name.lower(), type(e).__name__)
            except Exception as tracking_error:
                print('::warning::Run tracking failed', type(tracking_error).__name__)
            print(f"[ERROR] {name} failed: {e}")
            results[name] = {'found': 0, 'new': 0, 'skipped': 0, 'error': str(e)}
    
    final_count = active_records(database_url)
    
    # Final summary
    print("\n" + "="*70)
    print("[STATS] FINAL SUMMARY")
    print("="*70)
    print(f"\nScraping Results:")
    for name, stats in results.items():
        if 'error' in stats:
            print(f"  [ERROR] {name:20} - Failed: {stats['error'][:50]}")
        elif not stats['found']:
            print(f"  [WARN] {name:20} - No jobs returned")
        else:
            print(f"  [OK] {name:20} - Found: {stats['found']:3}, New: {stats['new']:3}, Skipped: {stats['skipped']:3}")
    
    print(f"\nTotals:")
    print(f"  [IN] Jobs found:         {total_found}")
    print(f"  [NEW] New jobs added:     {total_new}")
    print(f"  [SKIP]  Already existed:    {total_skipped}")
    print(f"  [STATS] Active source records:  {final_count}")
    
    print(f"\nCompleted: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)
    
    if any("error" in stats for stats in results.values()) or (batch != 'retry' and not total_found):
        sys.exit(1)

    # Suggest next steps
    print("\n[TIP] Next Steps:")
    print("   1. Run: python multi_page_dashboard.py")
    print("   2. Open: http://localhost:8050")
    print("   3. View your clean, deduplicated job data!")
    print("\n" + "="*70)


if __name__ == "__main__":
    main()
