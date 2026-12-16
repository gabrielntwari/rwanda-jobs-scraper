"""Keep operations snapshots out of the anonymous publication artifact."""
from pathlib import Path
import os
import psycopg2

with psycopg2.connect(os.environ['DATABASE_URL']) as db, db.cursor() as cur:
    for kind in ('insights','sources','archive'):
        body = Path('public-output',kind+'.json').read_text()
        cur.execute('''INSERT INTO job_alerts.reports(kind,payload) VALUES (%s,%s)
                       ON CONFLICT(kind) DO UPDATE SET payload=excluded.payload''',(kind,body))
