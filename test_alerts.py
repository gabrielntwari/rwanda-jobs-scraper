import os
import re
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from flask import Flask

import alerts
import notify_jobs


class AlertTests(unittest.TestCase):
    def test_filters(self):
        job = SimpleNamespace(title='Analyst',company='ABC',district='Huye',location_raw='Rwanda',
                              category='Employment',sector='Finance')
        prefs = dict(types=['Employment'],locations=['Kigali','huye'],keywords=['abc'],sectors=['finance'])
        self.assertTrue(notify_jobs.matches(job,prefs))
        for field in prefs:
            self.assertFalse(notify_jobs.matches(job,dict(prefs,**{field:['Other']})))

    def test_all_choices(self):
        from werkzeug.datastructures import MultiDict
        prefs = alerts.preferences(MultiDict(dict(all_types='on',keywords='Data',
            locations='Kigali',sectors='IT',all_sectors='on')))
        self.assertEqual(prefs['types'], alerts.TYPES)
        self.assertEqual(prefs['sectors'], [])
        job = SimpleNamespace(title='Data analyst',company='ABC',district='Kigali',location_raw='',
                              category='Internship',sector='Finance')
        self.assertTrue(notify_jobs.matches(job,prefs))
        job.district = 'Huye'
        self.assertFalse(notify_jobs.matches(job,prefs))
        prefs = alerts.preferences(MultiDict(dict(types='Internship',all_keywords='on',
                                                 all_locations='on',sectors='All')))
        self.assertTrue(notify_jobs.matches(job,prefs))
        job.category = 'Employment'
        self.assertFalse(notify_jobs.matches(job,prefs))

    def test_csrf(self):
        app = Flask(__name__)
        alerts.register(app)
        self.assertEqual(app.test_client().post('/alerts',data={'action':'save'}).status_code,403)

    @unittest.skipUnless(os.getenv('ALERT_TEST_DB'),'requires isolated test postgres')
    def test_subscription(self):
        with patch.dict(os.environ, DATABASE_URL=os.environ['ALERT_TEST_DB'],GMAIL_RELAY='',
                        ALERT_FROM='sender@example.org',RESEND_API_KEY='test'), \
                patch('alerts.requests.post') as mail:
            mail.return_value.status_code = 200
            mail.return_value.json.return_value = {'id':'simulated'}
            alerts.install()
            with alerts.database() as db:
                db.execute("INSERT INTO job_alerts.worker VALUES(true,true) ON CONFLICT DO NOTHING")
            app = Flask(__name__)
            app.testing = True
            alerts.register(app)
            c = app.test_client()
            base = 'https://localhost'
            page = c.get('/alerts',base_url=base)
            csrf = re.search('name="csrf" value="([^"]+)"',page.text)[1]
            def post(action, url='/alerts', **fields):
                return c.post(url,base_url=base,data=dict(csrf=csrf,action=action,**fields))
            email = 'sample@example.org'
            self.assertIn('Check your inbox',post('request',email=email).text)
            code = mail.call_args.kwargs['json']['text'].split()[1]
            self.assertIn('Invalid',post('verify',email=email,code='incorrect').text)
            self.assertEqual(post('verify',email=email,code=code).status_code,303)
            self.assertIsNone(alerts.verify(email,code))
            self.assertIn(email,c.get('/alerts',base_url=base).text)
            self.assertEqual(post('save',types='Employment',keywords='analyst',locations='Kigali').status_code,303)
            with alerts.database() as db:
                db.execute("""CREATE TABLE jobs(title text, company text, source text, sector text,
                    district text, location_raw text, employment_type text, education_level text,
                    posted_date date, deadline date, is_active boolean, source_url text,
                    scraped_at timestamptz, description text)""")
                db.execute("""INSERT INTO jobs SELECT role,'Example',src,'Finance','Kigali','Rwanda',
                    'Full time','',current_date-7,current_date+days,true,'https://example.org/'||src,
                    now()-age*interval '1 day','' FROM (VALUES
                    ('Analyst','a',7,0),('Analyst','b',7,0),('Manager','c',7,0),
                    ('Senior Analyst','f',7,0),('Analyst','d',-1,0),('Old analyst','e',7,1)) AS j(role,src,days,age)""")
            self.assertEqual(notify_jobs.dispatch(),1)
            self.assertEqual(notify_jobs.dispatch(),0)
            self.assertEqual(mail.call_count,2)
            payload = mail.call_args.kwargs['json']
            self.assertEqual(payload['to'],[email])
            self.assertIn('3 new matches',payload['text'])
            self.assertIn('Old analyst',payload['text'])
            post('save',types='Employment',locations='Kigali')
            self.assertEqual(notify_jobs.dispatch(),1)
            self.assertIn('Manager',mail.call_args.kwargs['json']['text'])
            self.assertNotIn('Analyst',mail.call_args.kwargs['json']['text'])
            self.assertEqual(notify_jobs.dispatch(),0)
            with alerts.database() as db:
                db.execute("UPDATE jobs SET source_url='https://example.org/repost' WHERE source='c'")
            self.assertEqual(notify_jobs.dispatch(),0)
            payload=mail.call_args.kwargs['json']
            path = payload['text'].splitlines()[-1].removeprefix(alerts.BASE)
            self.assertIn('Unsubscribe',c.get(path,base_url=base).text)
            self.assertIn('Alerts stopped',post('stop',path).text)
            self.assertIn('Alerts paused',c.get('/alerts',base_url=base).text)
            self.assertEqual(post('delete',confirm='yes').status_code,303)
            with alerts.database() as db:
                db.execute('SELECT * FROM job_alerts.accounts')
                self.assertFalse(db.fetchall())

    @unittest.skipUnless(os.getenv('ALERT_TEST_DB'),'requires isolated test postgres')
    def test_registration_without_email_service(self):
        with patch.dict(os.environ,DATABASE_URL=os.environ['ALERT_TEST_DB'],GMAIL_RELAY='',RESEND_API_KEY='',ALERT_FROM=''), \
                patch('alerts.requests.post') as mail:
            alerts.install()
            app = Flask(__name__)
            app.testing = True
            alerts.register(app)
            c = app.test_client()
            base = 'https://localhost'
            page = c.get('/alerts',base_url=base)
            self.assertIn('value="signup"',page.text)
            self.assertNotIn('disabled',page.text)
            csrf = re.search('name="csrf" value="([^"]+)"',page.text)[1]
            def post(action, **fields):
                return c.post('/alerts',base_url=base,data=dict(csrf=csrf,action=action,**fields))
            user = dict(email='draft@example.org',password='test password for signup')
            self.assertEqual(post('signup',confirm_password=user['password'],**user).status_code,303)
            self.assertEqual(post('save',types='Employment',locations='Huye').status_code,303)
            self.assertEqual(notify_jobs.dispatch(),0)
            post('logout')
            self.assertIn('Unable to sign in',post('login',email=user['email'],password='incorrect password').text)
            self.assertEqual(post('login',**user).status_code,303)
            profile = c.get('/alerts',base_url=base).text
            self.assertIn('Huye',profile)
            self.assertIn('Email verification pending',profile)
            self.assertEqual(post('delete',confirm='yes').status_code,303)
            mail.assert_not_called()

    def test_gmail(self):
        import hmac, json
        url = 'https://script.google.com/macros/s/unit_test/exec'
        secret = 'a'*72
        with patch.dict(os.environ,GMAIL_RELAY=url+'#'+secret), patch('alerts.requests.post') as post, patch('alerts.requests.get') as get:
            self.assertTrue(alerts.configured())
            post.return_value.status_code = 302
            post.return_value.headers = {'Location':'https://script.googleusercontent.com/macros/echo'}
            get.return_value.status_code = 200
            get.return_value.text = 'sent'
            alerts.send('one@example.invalid','Match — role','Sample','job')
            self.assertEqual(post.call_args.args[0],url)
            data = post.call_args.kwargs['json']
            self.assertEqual(json.loads(data['payload'])['email'],'one@example.invalid')
            self.assertEqual(data['signature'],hmac.new(secret.encode(),data['payload'].encode(),'sha256').hexdigest())
            get.return_value.text = 'quota'
            with self.assertRaises(RuntimeError):
                alerts.send('one@example.invalid','Match','Sample','job')
            post.return_value.headers = {'Location':'https://example.org/echo'}
            with self.assertRaises(RuntimeError):
                alerts.send('one@example.invalid','Match','Sample','job')

    @unittest.skipUnless(os.getenv('ALERT_TEST_DB'),'requires isolated test postgres')
    def test_transport_setup(self):
        import channels, json
        with patch.dict(os.environ,DATABASE_URL=os.environ['ALERT_TEST_DB'],TELEGRAM_BOT_TOKEN='simulated'):
            alerts.install()
            with alerts.database() as db:
                db.execute('INSERT INTO job_alerts.worker VALUES(true,true) ON CONFLICT DO NOTHING')
                channels.init_push(db)
                db.execute('SELECT push_public,push_private FROM job_alerts.worker')
                keys=db.fetchone()
                subscription={'endpoint':'https://fcm.googleapis.com/fcm/send/abc',
                              'keys':{'p256dh':keys['push_public'],'auth':'A'*22}}
                with patch('channels.PushSession.post') as http:
                    http.return_value.status_code=201
                    self.assertTrue(channels.push(subscription,keys['push_private'],3,alerts.BASE))
                    self.assertIn('authorization',http.call_args.kwargs['headers'])
                with self.assertRaises(ValueError):
                    channels.validate_push(json.dumps(dict(subscription,endpoint='https://example.com/')))
                code='A'*32
                db.execute("""INSERT INTO job_alerts.accounts(email,stop_key,tg_code,tg_until)
                              VALUES('bot@example.invalid','dummy',%s,now()+interval '1 hour')""",(code,))
                update={'update_id':1,'message':{'chat':{'type':'private','id':123},'text':'/start '+code}}
                with patch('channels.telegram',side_effect=[{'username':'example_bot'},[update]]):
                    channels.sync_bot(db)
                db.execute('DELETE FROM job_alerts.accounts WHERE tg_chat=123 RETURNING tg_code')
                self.assertIsNone(db.fetchone()['tg_code'])
