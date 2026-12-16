"""Only GitHub Actions needs the Gmail app password."""
import os
import secrets
import smtplib
import ssl
from email.message import EmailMessage

SENDER = 'rwandajobsalerts@gmail.com'


def connect():
    key = ''.join(os.environ['GMAIL_APP_PASSWORD'].split())
    smtp = smtplib.SMTP_SSL('smtp.gmail.com', 465, timeout=20, context=ssl.create_default_context())
    try:
        smtp.login(SENDER, key)
    except Exception:
        smtp.close()
        raise
    return smtp


def deliver(smtp, address, subject, text):
    message = EmailMessage()
    message['From'] = f'RwandaJobs <{SENDER}>'
    message['To'] = address
    message['Subject'] = subject
    message.set_content(text)
    smtp.send_message(message, from_addr=SENDER, to_addrs=[address])


def process(smtp):
    from mail_db import database, digest
    with database() as cur:
        cur.execute("""INSERT INTO job_alerts.worker(singleton,configured,gmail_ok) VALUES(true,true,now())
            ON CONFLICT(singleton) DO UPDATE SET gmail_ok=now()""")
        cur.execute("DELETE FROM job_alerts.mail_codes WHERE requested < now()-interval '2 hours'")
    for _ in range(20):
        with database() as cur:
            cur.execute("""SELECT a.id,a.email,c.binding FROM job_alerts.mail_codes c
                JOIN job_alerts.accounts a ON c.account=a.id
                WHERE c.issued IS NULL AND c.requested>now()-interval '1 hour'
                ORDER BY c.requested LIMIT 1 FOR UPDATE OF c SKIP LOCKED""")
            row = cur.fetchone()
            if not row:
                break
            code = secrets.token_hex(5).upper()
            purpose = 'reset your password' if row['binding']=='reset' else 'verify your email'
            deliver(smtp, row['email'], 'Your RwandaJobs confirmation code',
                    f'Use {code} to {purpose} on RwandaJobs. It expires in 15 minutes. '
                    'Never share this code. If you did not request it, ignore this email.')
            cur.execute("""UPDATE job_alerts.mail_codes SET issued=clock_timestamp(),digest=%s
                           WHERE account=%s""", (digest(row['binding']+code), row['id']))


def run():
    from mail_db import database
    with database() as cur:
        cur.execute("""SELECT 1 FROM job_alerts.worker WHERE singleton
            AND gmail_ok>now()-interval '25 minutes'
            AND NOT EXISTS (SELECT FROM job_alerts.mail_codes
                WHERE issued IS NULL AND requested>now()-interval '1 hour')""")
        if cur.fetchone():
            return
    with connect() as smtp:
        process(smtp)


if __name__ == '__main__' and os.getenv('GMAIL_APP_PASSWORD'):
    try:
        run()
    except Exception as exc:
        raise SystemExit('Account email worker failed: '+type(exc).__name__) from None
