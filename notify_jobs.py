"""Send new matching listings after collection. Never log addresses or email content."""
import csv
import os
import re
from urllib.parse import urlsplit
from pathlib import Path

import pandas as pd
from alerts import BASE, configured, database, digest, install, send
from quality import consolidate, recent_undated, reviewed, identity, key


def matches(row, prefs):
    def any_phrase(field, text):
        return not prefs[field] or any(term.casefold() in text.casefold() for term in prefs[field])
    classification = ' '.join([getattr(row,'industry',''),getattr(row,'job_function','')]).strip()
    return (row.category in prefs['types']
            and any_phrase('keywords',row.title+' '+row.company)
            and any_phrase('locations',row.district or 'Rwanda')
            and any_phrase('sectors',classification or row.sector))


def fingerprint(row):
    fields = [key(row.company),key(row.title),key(row.district),str(row.deadline)[:10],row.category]
    if not all(fields[:3]) or pd.isna(row.deadline):
        fields.extend([str(identity(row.source_url) or row.source_url)])
    return digest(repr(fields))


def candidates(cur):
    cur.execute("""SELECT title, company, source, sector, district, location_raw, employment_type,
        education_level, posted_date, deadline, is_active, source_url, source_job_id, scraped_at,
        left(description,1200) || ' ' || right(description,5000) AS evidence FROM jobs
        WHERE is_active
        ORDER BY scraped_at DESC""")
    rows = cur.fetchall()
    if not rows:
        return []
    with Path('registry/feeds.csv').open() as stream:
        employers = {r['key']:r['name'] for r in csv.DictReader(stream) if r['kind']=='Employer'}
    frame = consolidate(reviewed(pd.DataFrame(rows),employers),employers)
    frame['scraped_at'] = pd.to_datetime(frame.scraped_at,utc=True)
    now = pd.Timestamp.now('Africa/Kigali').tz_localize(None)
    today = now.normalize()
    recent = recent_undated(frame, today)
    valid = (frame.deadline.gt(now) | frame.deadline.eq(today)) | (frame.deadline.isna() & recent)
    frame = frame.loc[valid & frame.is_active].copy()
    frame['direct'] = frame.source.isin(employers)
    return list(frame.sort_values('direct',ascending=False,kind='stable').itertuples())


def deliver(cur, account, rows, channel='email'):
    from channels import push,telegram
    uid = account['id']
    since = account['since']
    if channel=='email':
        cur.execute("SELECT fingerprint FROM job_alerts.deliveries WHERE account=%s",(uid,))
        sent = {r['fingerprint'] for r in cur.fetchall()}
        receipts = []
        cur.execute("""SELECT count(DISTINCT (account,sent_at)) AS n FROM job_alerts.deliveries
            WHERE fingerprint LIKE 'email:%%' AND sent_at>now()-interval '24 hours'""")
        if cur.fetchone()['n']>=80:
            return 0
    else:
        since = max(since,account[channel+'_since'])
    items = []
    for row in rows:
        if (channel!="email" and row.scraped_at < since) or not matches(row,account['prefs']):
            continue
        link = row.source_url or ''
        if not re.fullmatch(r'https?://[^\s]+',link) or not urlsplit(link).hostname:
            continue
        signature = fingerprint(row)
        if channel=='email':
            # Same identifiers as the V2 save handler. Retain historical receipts.
            keys = [signature, 'email:'+digest(link.strip())]
            if row.company and pd.notna(row.deadline):
                role = '|'.join(str(x or '').strip().lower() for x in
                                (row.company,row.title,row.district,str(row.deadline)[:10]))
                keys.append('role:'+digest(role))
            if sent.intersection(keys):
                continue
            sent.update(keys)
            receipts.extend(keys)
            items.append(row)
            if len(items)>=50:
                break
        else:
            cur.execute("""INSERT INTO job_alerts.deliveries(account,fingerprint) VALUES (%s,%s)
                           ON CONFLICT DO NOTHING RETURNING account""",(uid,channel+':'+signature))
            if cur.fetchone():
                items.append(row)
    if not items:
        return 0
    count = len(items)
    heading = f'RwandaJobs — {count} new match' + ('es' if count!=1 else '')
    if channel=='push':
        cur.execute('SELECT push_private FROM job_alerts.worker WHERE singleton')
        if not push(account['push_sub'],cur.fetchone()['push_private'],count,BASE):
            cur.execute('UPDATE job_alerts.accounts SET push_sub=NULL WHERE id=%s',(uid,))
            return 0
    elif channel=='tg':
        text = heading+'\n'+'\n'.join(r.title[:120] for r in items[:5])
        telegram('sendMessage',chat_id=account['tg_chat'],text=text+f'\n{BASE}/alerts#matches\n/stop',
                 disable_web_page_preview=True)
    else:
        cur.execute('''INSERT INTO job_alerts.deliveries(account,fingerprint)
                       SELECT %s,unnest(%s::text[])''',(uid,receipts))
        lines = [heading]
        for row in items:
            lines.extend(['',row.title,row.company or 'Employer unspecified',
                          row.district or row.location_raw or 'Rwanda'])
            if pd.notna(row.deadline):
                lines.append('Deadline '+row.deadline.strftime('%d %B %Y'))
            lines.append(row.source_url)
        lines += ['', 'All matches and preferences', BASE+'/alerts#matches',
                  '', 'Unsubscribe', BASE+'/alerts?unsubscribe='+account['stop_key']]
        send(account['email'],heading,'\n'.join(lines),digest(str(uid)+fingerprint(items[0])))
        cur.execute('UPDATE job_alerts.accounts SET last_digest=now() WHERE id=%s',(uid,))
    return 1


def dispatch():
    with database() as cur:
        cur.execute('''SELECT id FROM job_alerts.accounts WHERE prefs IS NOT NULL AND
            ((verified AND enabled) OR push_sub IS NOT NULL OR tg_chat IS NOT NULL)
            ORDER BY last_digest NULLS FIRST,id''')
        ids = [r['id'] for r in cur.fetchall()]
        if not ids:
            return 0
        rows = candidates(cur)
    sent = failures = 0
    for uid in ids:
        for channel in ('email','push','tg'):
            if channel=='email' and not configured() or channel=='tg' and not os.getenv('TELEGRAM_BOT_TOKEN'):
                continue
            try:
                with database() as cur:
                    cur.execute("""SELECT *
                        FROM job_alerts.accounts WHERE id=%s FOR UPDATE SKIP LOCKED""",(uid,))
                    a = cur.fetchone()
                    if not a or not a['prefs']:
                        continue
                    if channel=='email' and not (a['verified'] and a['enabled']):
                        continue
                    if channel=='push' and not a['push_sub'] or channel=='tg' and not a['tg_chat']:
                        continue
                    sent += deliver(cur,a,rows,channel)
            except Exception as exc:
                failures += 1
                print(channel,'delivery deferred:',type(exc).__name__)
    if failures:
        raise RuntimeError('Some deliveries failed. They will be retried.')
    return sent


if __name__=='__main__':
    from channels import init_push,sync_bot
    install()
    with database() as cur:
        cur.execute('''INSERT INTO job_alerts.worker VALUES (true,%s)
                       ON CONFLICT(singleton) DO UPDATE SET configured=excluded.configured''',(configured(),))
        init_push(cur)
    try:
        with database() as cur:
            sync_bot(cur)
    except Exception as exc:
        print('::warning::Telegram sync failed',type(exc).__name__)
    if not configured():
        print('::warning::Email paused. Configure MAIL_APP_PASSWORD, GMAIL_RELAY or both RESEND_API_KEY and ALERT_FROM in Actions secrets.')
    if not os.getenv('TELEGRAM_BOT_TOKEN'):
        print('Telegram awaiting bot token')
    print('Notifications accepted:',dispatch())
