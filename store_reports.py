"""Write private reports and append only moderated, public fields to the live feed."""
import json
import os
from pathlib import Path
import psycopg2
from quality import industry, job_function, listing_employer, key

def publish(cur, folder):
    jobs=json.loads((folder/'jobs.json').read_text())
    insights=json.loads((folder/'insights.json').read_text())
    archive=json.loads((folder/'archive.json').read_text())
    urls={r['source_url'] for r in jobs['rows']}
    seen={(key(r['title']),listing_employer(r['company'])) for r in jobs['rows']}
    cur.execute("""SELECT title,company,district,url,deadline::text,
               (created_at at time zone 'Africa/Kigali')::date::text,
               deadline >= (now() at time zone 'Africa/Kigali')::date
               FROM job_alerts.submissions WHERE status='Approved' ORDER BY id DESC""")
    for title,company,district,url,end,added,active in cur.fetchall():
        pair=key(title),listing_employer(company)
        if not url.startswith('https://') or url in urls or pair in seen:
            continue
        seen.add(pair)
        urls.add(url)
        summary=dict(category='Employment',company=company,district=district,source='Employer submission',
                     added=added,industry=industry(company),job_function=job_function(title),experience='',skills_text='',pay='')
        insights['rows'].append(summary)
        target=jobs if active else archive
        target['rows'].append(dict(summary,title=title,source_url=url,deadline=end+'T23:59:59+02:00',
                                   deadline_conflict=False,posted=None,listed=added,education='',archive_at=None))
    (folder/'jobs.json').write_text(json.dumps(jobs,ensure_ascii=False,separators=(',',':')))
    for kind,data in [('insights',insights),('sources',json.loads((folder/'sources.json').read_text())),('archive',archive)]:
        cur.execute('''INSERT INTO job_alerts.reports(kind,payload) VALUES (%s,%s)
                       ON CONFLICT(kind) DO UPDATE SET payload=excluded.payload''',(kind,json.dumps(data,ensure_ascii=False)))

if __name__=='__main__':
    with psycopg2.connect(os.environ['DATABASE_URL']) as db, db.cursor() as cur:
        publish(cur,Path('public-output'))
