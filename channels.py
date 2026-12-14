"""Opt-in browser and Telegram delivery. Transport secrets stay in the worker."""
import base64
import json
import os
import re
from urllib.parse import urlsplit

import requests

PUSH_HOSTS = {'fcm.googleapis.com','updates.push.services.mozilla.com',
              'web.push.apple.com','push.services.mozilla.com'}


def validate_push(raw):
    if len(raw)>4096:
        raise ValueError()
    sub = json.loads(raw)
    endpoint = sub['endpoint']
    url = urlsplit(endpoint)
    if (url.scheme!='https' or url.netloc not in PUSH_HOSTS or url.fragment
            or not re.fullmatch(r'/[A-Za-z0-9:_./%=-]+',url.path) or url.query):
        raise ValueError()
    keys = sub['keys']
    for k,n in [('p256dh',87),('auth',22)]:
        if not re.fullmatch('[A-Za-z0-9_-]{'+str(n)+'}',keys[k]):
            raise ValueError()
    return dict(endpoint=endpoint,keys={k:keys[k] for k in ('p256dh','auth')})


def init_push(cur):
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives import serialization as ser
    key = ec.generate_private_key(ec.SECP256R1())
    private = key.private_bytes(ser.Encoding.DER,ser.PrivateFormat.PKCS8,ser.NoEncryption())
    public = key.public_key().public_bytes(ser.Encoding.X962,ser.PublicFormat.UncompressedPoint)
    encode = lambda value: base64.urlsafe_b64encode(value).decode().rstrip('=')
    cur.execute('''UPDATE job_alerts.worker SET push_public=%s,push_private=%s
                   WHERE singleton AND push_private IS NULL''',(encode(public),encode(private)))


class PushSession(requests.Session):
    def request(self,*args,**kwargs):
        kwargs['allow_redirects'] = False
        return super().request(*args,**kwargs)


def push(subscription,private,count,base):
    from pywebpush import webpush, WebPushException
    from py_vapid import Vapid
    # RFC 8292 permits an HTTPS contact URI. The library defaults to mailto only.
    signer = Vapid.from_string(private)
    signer.conf['no-strict'] = True
    safe = validate_push(json.dumps(subscription))
    try:
        with PushSession() as client:
            response = webpush(subscription_info=safe, data=json.dumps({'count':count}),
                vapid_private_key=signer,vapid_claims={'sub':base+'/'},
                ttl=86400,timeout=10,requests_session=client)
            if not 200<=response.status_code<300:
                raise RuntimeError('Push rejected')
        return True
    except WebPushException as exc:
        if getattr(exc.response,'status_code',None) in (404,410):
            return False
        raise


def telegram(method, **params):
    token = os.environ['TELEGRAM_BOT_TOKEN']
    response = requests.post(f'https://api.telegram.org/bot{token}/{method}',
                             json=params,timeout=10,allow_redirects=False)
    if response.status_code!=200 or not response.json().get('ok'):
        raise RuntimeError('Telegram unavailable')
    return response.json()['result']


def sync_bot(cur):
    if not os.getenv('TELEGRAM_BOT_TOKEN'):
        cur.execute('UPDATE job_alerts.worker SET bot_name=NULL')
        return
    name = telegram('getMe')['username']
    cur.execute('SELECT bot_offset FROM job_alerts.worker WHERE singleton FOR UPDATE')
    offset = cur.fetchone()['bot_offset']
    for item in telegram('getUpdates',offset=offset,allowed_updates=['message'],timeout=0):
        offset = max(offset,item['update_id']+1)
        msg = item.get('message',{})
        chat = msg.get('chat',{})
        if chat.get('type')!='private':
            continue
        text = msg.get('text','')
        if text=='/stop':
            cur.execute('UPDATE job_alerts.accounts SET tg_chat=NULL,tg_code=NULL WHERE tg_chat=%s',(chat['id'],))
        elif re.fullmatch(r'/start [\w-]{32}',text):
            cur.execute('''UPDATE job_alerts.accounts SET tg_chat=%s,tg_since=now(),tg_code=NULL
                WHERE tg_code=%s AND tg_until>now() AND NOT EXISTS
                (SELECT 1 FROM job_alerts.accounts WHERE tg_chat=%s)''',
                (chat['id'],text.split()[1],chat['id']))
    cur.execute('UPDATE job_alerts.worker SET bot_name=%s,bot_offset=%s',(name,offset))
