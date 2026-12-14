"""Send new matching listings after collection. Never log addresses or email content."""
import csv
import re
from urllib.parse import urlsplit
from pathlib import Path

import pandas as pd
from alerts import BASE, configured, database, digest, install, send
from quality import reviewed, identity, key


def matches(row, prefs):
    def any_phrase(field, text):
        return not prefs[field] or any(term.casefold() in text.casefold() for term in prefs[field])
    return (row.category in prefs['types']
            and any_phrase('keywords',row.title+' '+row.company)
            and any_phrase('locations',row.district+' '+(row.location_raw or ''))
            and any_phrase('sectors',row.sector))


def fingerprint(row):
    fields = [key(row.company),key(row.title),key(row.district),str(row.deadline)[:10],row.category]
    if not all(fields[:3]) or pd.isna(row.deadline):
        fields.extend([str(identity(row.source_url) or row.source_url)])
    return digest(repr(fields))


def candidates(cur):
    cur.execute("""SELECT title, company, source, sector, district, location_raw, employment_type,
        education_level, posted_date, deadline, is_active, source_url, scraped_at,
        left(description,1200) AS evidence FROM jobs
        WHERE is_active AND scraped_at >= (SELECT min(since) FROM job_alerts.accounts WHERE verified AND enabled)
        ORDER BY scraped_at DESC""")
    rows = cur.fetchall()
    if not rows:
        return []
    with Path('registry/feeds.csv').open() as stream:
        employers = {r['key']:r['name'] for r in csv.DictReader(stream) if r['kind']=='Employer'}
    frame = reviewed(pd.DataFrame(rows),employers)
    frame['scraped_at'] = pd.to_datetime(frame.scraped_at,utc=True)
    today = pd.Timestamp.now('Africa/Kigali').tz_localize(None).normalize()
    recent = frame.posted_date.fillna(frame.scraped_at.dt.tz_localize(None)).between(today-pd.Timedelta(days=29),today)
    valid = frame.deadline.ge(today) | (frame.deadline.isna() & recent)
    frame = frame.loc[valid & frame.is_active].copy()
    frame['direct'] = frame.source.isin(employers)
    return list(frame.sort_values('direct',ascending=False,kind='stable').itertuples())


def deliver(cur, account, rows):
    sent = 0
    for row in rows:
        if row.scraped_at < account['since'] or not matches(row, account['prefs']):
            continue
        link = row.source_url or ''
        if not re.fullmatch(r'https?://[^\s]+',link) or not urlsplit(link).hostname:
            continue
        signature = fingerprint(row)
        cur.execute("""INSERT INTO job_alerts.deliveries(account,fingerprint) VALUES (%s,%s)
                       ON CONFLICT DO NOTHING RETURNING account""",(account['id'],signature))
        if not cur.fetchone():
            continue
        description = [row.title,row.company or 'Employer unspecified',row.district or row.location_raw or 'Rwanda']
        if pd.notna(row.deadline):
            description.append('Deadline '+row.deadline.strftime('%d %B %Y'))
        body = '\n'.join(description)+f'\n\nView and apply\n{link}\n\nManage preferences\n{BASE}/alerts'
        body += f"\n\nUnsubscribe\n{BASE}/alerts?unsubscribe={account['stop_key']}"
        send(account['email'],'RwandaJobs match — '+row.title[:110],body,
             digest(str(account['id'])+signature))
        sent += 1
        # Keep a single transaction short. Remaining matches stay eligible on the next run.
        if sent >= 10:
            break
    return sent


def dispatch():
    with database() as cur:
        cur.execute('SELECT id FROM job_alerts.accounts WHERE verified AND enabled')
        ids = [r['id'] for r in cur.fetchall()]
        if not ids:
            return 0
        rows = candidates(cur)
    sent = failures = 0
    for uid in ids:
        try:
            with database() as cur:
                cur.execute('SELECT * FROM job_alerts.accounts WHERE id=%s AND verified AND enabled FOR UPDATE SKIP LOCKED',(uid,))
                account = cur.fetchone()
                if account:
                    sent += deliver(cur,account,rows)
        except Exception as exc:
            failures += 1
            print('Delivery deferred:',type(exc).__name__)
    if failures:
        raise RuntimeError('Some deliveries failed. They will be retried.')
    return sent


if __name__=='__main__':
    install()
    with database() as cur:
        cur.execute('''INSERT INTO job_alerts.worker VALUES (true,%s)
                       ON CONFLICT(singleton) DO UPDATE SET configured=excluded.configured''',(configured(),))
    if not configured():
        print('::warning::Email paused. Configure GMAIL_RELAY or both RESEND_API_KEY and ALERT_FROM in Actions secrets.')
    else:
        print('Notifications accepted:',dispatch())
