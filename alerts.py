"""Email-verified RwandaJobs accounts. Only hashed browser sessions and codes persist."""
import hashlib
import hmac
import json
import time
from urllib.parse import urlsplit
import os
import re
import secrets
from contextlib import closing, contextmanager
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, RealDictCursor
import requests
from werkzeug.security import check_password_hash, generate_password_hash
from flask import Response, abort, make_response, redirect, render_template, request
from quality import DISTRICTS, TYPES

BASE = 'https://rwanda-jobs-scraper.onrender.com'
SESSION = '__Host-rj-session'
CSRF = '__Host-rj-form'
FIELDS = ['keywords','locations','sectors']


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


@contextmanager
def database():
    with closing(psycopg2.connect(os.environ['DATABASE_URL'], connect_timeout=8)) as db:
        with db, db.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SET LOCAL TIME ZONE 'UTC'")
            cur.execute("SET LOCAL lock_timeout='5s'")
            yield cur


def install():
    with database() as cur:
        cur.execute(Path(__file__).with_name('alerts.sql').read_text())


def gmail_relay():
    url, _, key = os.getenv('GMAIL_RELAY','').strip().partition('#')
    if (re.fullmatch(r'https://script\.google\.com/macros/s/[A-Za-z0-9_-]+/exec',url)
            and re.fullmatch(r'[a-f0-9-]{72}',key)):
        return url,key
    return None


def configured():
    if os.getenv('GMAIL_RELAY'):
        return bool(gmail_relay())
    return bool(os.getenv('RESEND_API_KEY') and os.getenv('ALERT_FROM'))


def available():
    if not configured():
        return False
    try:
        with database() as cur:
            cur.execute('SELECT configured FROM job_alerts.worker WHERE singleton')
            row = cur.fetchone()
            return bool(row and row['configured'])
    except psycopg2.Error:
        return False


def send(email, subject, body, key):
    if os.getenv('GMAIL_RELAY'):
        relay = gmail_relay()
        if not relay:
            raise RuntimeError('Invalid Gmail configuration')
        url, secret = relay
        payload = json.dumps(dict(email=email,subject=subject,body=body,
                                  id=digest(key),timestamp=int(time.time())))
        signature = hmac.new(secret.encode(),payload.encode(),'sha256').hexdigest()
        response = requests.post(url,json=dict(payload=payload,signature=signature),
                                 timeout=15,allow_redirects=False)
        if response.status_code in (302,303):
            target = response.headers.get('Location','')
            parts = urlsplit(target)
            if parts.scheme!='https' or parts.netloc!='script.googleusercontent.com':
                raise RuntimeError('Gmail deployment needs review')
            response = requests.get(target,timeout=8,allow_redirects=False)
        if response.status_code!=200 or response.text.strip()!='sent':
            raise RuntimeError('Gmail delivery unavailable')
        return
    response = requests.post('https://api.resend.com/emails',
        headers={'Authorization':'Bearer '+os.environ['RESEND_API_KEY'],'Idempotency-Key':key},
        json={'from':os.environ['ALERT_FROM'],'to':[email],'subject':subject,'text':body},
        timeout=10,allow_redirects=False)
    if response.status_code not in (200,201) or not response.json().get('id'):
        raise RuntimeError('Mail provider rejected request')


def issue(email):
    code = secrets.token_hex(5).upper()
    address = digest(email)
    with database() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(421183)")
        cur.execute("DELETE FROM job_alerts.codes WHERE issued < now()-interval '15 minutes'")
        cur.execute("SELECT count(*) AS n FROM job_alerts.codes WHERE issued > now()-interval '1 minute'")
        if cur.fetchone()['n'] >= 20:
            return False
        cur.execute("""INSERT INTO job_alerts.codes(address_hash,digest) VALUES (%s,%s)
            ON CONFLICT(address_hash) DO UPDATE SET digest=excluded.digest, issued=now(), attempts=0
            WHERE job_alerts.codes.issued < now()-interval '90 seconds' RETURNING address_hash""",
            (address,digest(email+code)))
        if not cur.fetchone():
            return False
    send(email,'Your RwandaJobs confirmation code',
         f'Use {code} to sign in or create your RwandaJobs account. This code expires in 15 minutes. '
         'Never share it. If you did not request this code, ignore this email.',secrets.token_hex(24))
    return True


def password_session(email, password, create):
    token = secrets.token_urlsafe(32)
    with database() as cur:
        if create:
            cur.execute("""INSERT INTO job_alerts.accounts
                (email,password_hash,session_hash,expires,stop_key,verified)
                VALUES (%s,%s,%s,now()+interval '30 days',%s,false)
                ON CONFLICT(email) DO NOTHING RETURNING id""",
                (email,generate_password_hash(password),digest(token),secrets.token_urlsafe(32)))
            return token if cur.fetchone() else None
        cur.execute("""SELECT password_hash, retry_after>now() AS locked FROM job_alerts.accounts
                       WHERE email=%s FOR UPDATE""",(email,))
        row = cur.fetchone()
        if not row or not row['password_hash'] or row['locked']:
            return None
        if not check_password_hash(row['password_hash'],password):
            cur.execute("""UPDATE job_alerts.accounts SET failures=(failures+1)%%5,
                retry_after=CASE WHEN failures>=4 THEN now()+interval '15 minutes' END
                WHERE email=%s""",(email,))
            return None
        cur.execute("""UPDATE job_alerts.accounts SET session_hash=%s,expires=now()+interval '30 days',
                    failures=0,retry_after=NULL WHERE email=%s""",(digest(token),email))
    return token


def verify(email, code, sid=None):
    token = secrets.token_urlsafe(32)
    with database() as cur:
        cur.execute("""UPDATE job_alerts.codes SET attempts=attempts+1
            WHERE address_hash=%s AND attempts<5 AND issued>now()-interval '15 minutes'
            RETURNING digest""",(digest(email),))
        row = cur.fetchone()
        if not row or not secrets.compare_digest(row['digest'],digest(email+code.upper())):
            return None
        cur.execute('DELETE FROM job_alerts.codes WHERE address_hash=%s',(digest(email),))
        cur.execute("""UPDATE job_alerts.accounts SET push_sub=NULL,tg_chat=NULL,tg_code=NULL
            WHERE email=%s AND NOT verified AND (session_hash IS DISTINCT FROM %s OR expires<=now())""",
            (email,digest(sid or '')))
        # An inbox owner claiming an unknown draft must never inherit its password.
        cur.execute("""INSERT INTO job_alerts.accounts AS a(email,session_hash,expires,stop_key,verified)
            VALUES (%s,%s,now()+interval '30 days',%s,true)
            ON CONFLICT(email) DO UPDATE SET
            password_hash=CASE WHEN a.verified OR (a.session_hash=%s AND a.expires>now())
                THEN a.password_hash END,
            prefs=CASE WHEN a.verified OR (a.session_hash=%s AND a.expires>now()) THEN a.prefs END,
            verified=true, failures=0,retry_after=NULL,
            session_hash=excluded.session_hash,expires=excluded.expires""",
            (email,digest(token),secrets.token_urlsafe(32),digest(sid or ''),digest(sid or '')))
    return token


def preferences(form):
    prefs = {field:list(dict.fromkeys(x.strip() for x in form.get(field,'').split(',') if x.strip()))
             for field in FIELDS}
    for field in FIELDS:
        if form.get('all_'+field) or [x.casefold() for x in prefs[field]] == ['all']:
            prefs[field] = []
    prefs['types'] = TYPES.copy() if form.get('all_types') else [
        t for t in TYPES if t in form.getlist('types')]
    if not prefs['types'] or any(len(items)>12 or any(len(x)>80 for x in items) for items in prefs.values()):
        raise ValueError('Choose at least one listing type and use up to 12 short phrases per field.')
    return prefs


def protect(response):
    response.headers.update({'Cache-Control':'no-store','Referrer-Policy':'no-referrer',
        'X-Frame-Options':'DENY','Content-Security-Policy':"default-src 'self'; form-action 'self'; frame-ancestors 'none'"})
    return response


def register(server, inbox=None):
    @server.get('/alerts-worker.js')
    def notification_worker():
        return Response(Path(__file__).with_name('alerts-worker.js').read_text(),
                        mimetype='application/javascript',headers={'Cache-Control':'no-cache'})

    @server.route('/alerts',methods=['GET','POST'])
    def account_page():
        csrf = request.cookies.get(CSRF) or secrets.token_urlsafe(32)
        sid = request.cookies.get(SESSION)
        account = None

        def page(message='',email='',stop=False,check=False,status=200):
            results = None
            if account and account['prefs'] and inbox and not action:
                try:
                    results = inbox(account['prefs'],account['since'])
                except Exception as exc:
                    server.logger.warning('Job matches unavailable: %s',type(exc).__name__)
            response = make_response(render_template('alerts.html',csrf=csrf,account=account,results=results,
                districts=['Kigali']+DISTRICTS,types=TYPES,ready=available() if not check and not stop else True,
                login=request.args.get('mode')=='login',saved=request.args.get('saved')=='1',
                message=message,email=email,stop=stop,check=check),status)
            response.set_cookie(CSRF,csrf,secure=True,httponly=True,samesite='Lax')
            return protect(response)

        if request.method=='POST':
            if not secrets.compare_digest(request.form.get('csrf','').encode(),csrf.encode()):
                abort(403)
            action = request.form.get('action')
        else:
            if request.args.get('unsubscribe'):
                return page(stop=True)
            action = None
        if action=='stop':
            with database() as cur:
                cur.execute('UPDATE job_alerts.accounts SET enabled=false WHERE stop_key=%s',
                            (request.args.get('unsubscribe',''),))
            return page('Alerts stopped for this subscription. Sign in to enable them again.')
        def signed_in(token):
            response = redirect('/alerts',303)
            response.set_cookie(SESSION,token,secure=True,httponly=True,samesite='Lax',max_age=2592000)
            return protect(response)

        if action in ('request','verify','signup','login'):
            email = request.form.get('email','').strip().lower()
            if len(email)>254 or not re.fullmatch(r'[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,63}',email):
                return page('Enter a valid email address.')
            if action in ('signup','login'):
                password = request.form.get('password','')
                if not 12 <= len(password) <= 128:
                    return page('Use a password between 12 and 128 characters.',email)
                if action=='signup' and password!=request.form.get('confirm_password'):
                    return page('The passwords do not match. Try again.',email)
                token = password_session(email,password,action=='signup')
                if token:
                    return signed_in(token)
                return page('This email is already registered. Choose Sign in.' if action=='signup'
                            else 'Unable to sign in. Check your details or wait 15 minutes after five failed attempts.',email)
            if not available():
                return page('Email delivery is not configured yet.',status=503)
            if action=='request':
                try:
                    sent = issue(email)
                except (requests.RequestException,RuntimeError):
                    return page('Email delivery failed. Try again in two minutes.',status=503)
                return page('Check your inbox for a code.' if sent else
                            'Use the last code sent or wait two minutes before trying again.',email,check=True)
            token = verify(email,request.form.get('code','').strip(),sid)
            if not token:
                return page('Invalid or expired code. Try again or request a new one.',email,check=True)
            return signed_in(token)
        if sid:
            with database() as cur:
                cur.execute("""SELECT id,email,prefs,enabled,verified,since,
                    push_sub IS NOT NULL AS push_on,tg_chat IS NOT NULL AS tg_on,
                    CASE WHEN tg_until>now() THEN tg_code END AS pairing,
                    (SELECT push_public FROM job_alerts.worker WHERE singleton) AS push_public,
                    (SELECT bot_name FROM job_alerts.worker WHERE singleton) AS bot
                    FROM job_alerts.accounts
                    WHERE session_hash=%s AND expires>now() FOR UPDATE""",(digest(sid),))
                account = cur.fetchone()
                if account and action:
                    uid = account['id']
                    if action=='save':
                        try:
                            prefs = preferences(request.form)
                        except ValueError as exc:
                            return page(str(exc))
                        cur.execute("""UPDATE job_alerts.accounts SET enabled=verified,prefs=%s,since=now(),
                            stop_key=%s WHERE id=%s""",(Json(prefs),secrets.token_urlsafe(32),uid))
                    elif action=='push' and account['prefs'] and account['push_public']:
                        from channels import validate_push
                        try:
                            sub = validate_push(request.form.get('subscription',''))
                        except (ValueError,TypeError,KeyError,AttributeError):
                            abort(400)
                        try:
                            cur.execute('UPDATE job_alerts.accounts SET push_sub=%s,push_since=now() WHERE id=%s',
                                        (Json(sub),uid))
                        except psycopg2.errors.UniqueViolation:
                            abort(409)
                    elif action=='unpush':
                        cur.execute('UPDATE job_alerts.accounts SET push_sub=NULL WHERE id=%s',(uid,))
                    elif action=='pair' and account['prefs'] and account['bot']:
                        cur.execute("UPDATE job_alerts.accounts SET tg_code=%s,tg_until=now()+interval '2 hours' WHERE id=%s",
                                    (secrets.token_urlsafe(24),uid))
                    elif action=='unpair':
                        cur.execute('UPDATE job_alerts.accounts SET tg_code=NULL,tg_chat=NULL WHERE id=%s',(uid,))
                    elif action=='pause':
                        cur.execute('UPDATE job_alerts.accounts SET enabled=false WHERE id=%s',(uid,))
                    elif action in ('logout','delete'):
                        if action=='delete':
                            if request.form.get('confirm')!='yes':
                                return page('Confirm account deletion first.')
                            cur.execute('DELETE FROM job_alerts.codes WHERE address_hash=%s',(digest(account['email']),))
                            cur.execute('DELETE FROM job_alerts.accounts WHERE id=%s',(uid,))
                        else:
                            cur.execute('UPDATE job_alerts.accounts SET session_hash=NULL WHERE id=%s',(uid,))
                        response = redirect('/alerts',303)
                        response.delete_cookie(SESSION,secure=True,httponly=True,samesite='Lax')
                        return protect(response)
                    else:
                        abort(400)
                    return protect(redirect('/alerts?saved=1' if action=='save' else '/alerts',303))
        return page('Sign in again to continue.' if action else '')
