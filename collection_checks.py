"""Shared scheduling rules and non-destructive post-collection audit."""
import csv
from pathlib import Path

import pandas as pd

from db_adapter import SupabaseAdapter
from quality import standardize, consolidate, reviewed


def failed_sources():
    with SupabaseAdapter() as db:
        db.cursor.execute("""
            SELECT DISTINCT ON (source) source, status
            FROM scraper_runs WHERE status IN ('completed', 'failed')
            ORDER BY source, id DESC
        """)
        return {source for source, status in db.cursor.fetchall() if status == 'failed'}


def due(key, kind, batch, failed):
    if batch == 'all':  # manual collection
        return True
    if batch == 'retry':
        return key in failed
    return kind == batch and key not in failed


def record_result(key, error=None):
    with SupabaseAdapter() as db:
        db.complete_run(db.start_run(key), 0, 0, 0, error)


def audit(frame, employers):
    normalized = standardize(frame)
    merged = consolidate(normalized, employers)
    urls = normalized.source_url.fillna('').str.strip()
    return {
        'records': len(frame),
        'cross-source duplicates': len(frame) - len(merged),
        'repeated URLs': int(urls[urls != ''].duplicated().sum()),
        'missing titles': int(normalized.title.eq('').sum()),
        'missing companies': int(normalized.company.eq('').sum()),
        'invalid links': int((~urls.str.match(r'^https?://[^/\s]+(?:/|$)', case=False)).sum()),
        'deadline before posting': int((pd.to_datetime(frame.deadline, errors='coerce', utc=True)
                                        < pd.to_datetime(frame.posted_date, errors='coerce', utc=True)).sum()),
    }


def main():
    with Path('registry/feeds.csv').open() as stream:
        employers = {r['key']:r['name'] for r in csv.DictReader(stream) if r['kind'] == 'Employer'}
    with SupabaseAdapter() as db:
        db.cursor.execute("""
            SELECT title, company, source, sector, district, employment_type,
                   education_level, posted_date, deadline, scraped_at, is_active, source_url,
                   left(description,1200) || ' ' || right(description,5000) AS evidence
            FROM jobs ORDER BY scraped_at DESC
        """)
        frame = pd.DataFrame(db.cursor.fetchall(), columns=[c[0] for c in db.cursor.description])
    public = reviewed(frame, employers)
    print('Raw rows:',len(frame),'Reviewed rows:',len(public))
    for label, data in [('Raw',standardize(frame)),('Reviewed',public)]:
        print(label,'missing employers by source:',data.loc[data.company.eq(''),'source'].value_counts().to_dict())
        print(label,'missing titles:',int(data.title.eq('').sum()))
        print(label,'conflicting dates:',int((pd.to_datetime(data.deadline)<pd.to_datetime(data.posted_date)).sum()))
    repeated = public.source_url.duplicated()
    print('Repeated URLs by source:',public.loc[repeated,'source'].value_counts().to_dict())
    print('Duplicate listings consolidated for display:',len(public)-len(consolidate(public,employers)))
    for name, count in audit(public, employers).items():
        prefix = '::warning::' if count and name != 'records' else ''
        print(f'{prefix}{name}: {count}')


if __name__ == '__main__':
    main()
