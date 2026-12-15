import unittest
import pandas as pd
from unittest.mock import patch
import multi_page_dashboard as app


class CoverageTests(unittest.TestCase):
    def test_recent_unknown_deadlines(self):
        today = pd.Timestamp.now("Africa/Kigali").tz_localize(None).normalize()
        old = today - pd.Timedelta(days=45)
        future = today + pd.Timedelta(days=4)
        df = pd.DataFrame({
            "is_active": [True] * 6,
            "deadline": [future, old, None, None, None, None],
            "posted_date": [old, today, today, old, None, None],
            "scraped_at": [today, today, old, today, today, old],
            "source": ["mifotra", "expired", "unjobs", "stale", "jobwebrwanda", "old"],
        })
        df["time_to_deadline"] = df.deadline - today
        df["days_to_deadline"] = df.time_to_deadline.dt.days
        self.assertEqual(app.visible_listings(df).source.tolist(), ["mifotra", "unjobs", "jobwebrwanda"])
        with patch.object(app, "get_jobs_data", return_value=df):
            for mode, num in [("unknown", 2), ("dated", 1), ("7", 1), ("all", 3)]:
                with patch.object(app, "_deadline_presentation", return_value=(None, None)) as render:
                    app.update_job_cards("", "all", "all", "all", mode, "deadline", 0, 0, [], [], 12)
                    self.assertEqual(render.call_count, num)

    def test_insights_include_every_record_while_search_only_shows_available(self):
        today = pd.Timestamp.now("Africa/Kigali").tz_localize(None).normalize()
        old = today - pd.Timedelta(days=180)
        future = today + pd.Timedelta(days=5)
        df = pd.DataFrame({
            "posted_date": [today, old, old, None],
            "employment_type": ["Full-time", "Full time", "Contract", None],
            "company": ["Current", "Expired Co", "Inactive Co", "Undated Co"],
            "is_active": [True, True, False, True],
            "deadline": [future, old, future, None],
            "scraped_at": [today, old, old, old],
            "district": ["Huye"] * 4, "sector": ["IT"] * 4,
            "source": ["unjobs", "jobnziza", "newtimes", "impactpool"],
        })
        df["days_to_deadline"] = (df.deadline - today).dt.days
        self.assertEqual(app.visible_listings(df).company.tolist(), ["Current"])
        with patch.object(app, "get_jobs_data", return_value=df):
            page = app.create_market_insights_page()
            for name in df.company:
                self.assertIn(name, str(page))
            self.assertEqual(next(c for c in page._traverse() if getattr(c, "id", "") == "history-days").value, "all")
            self.assertEqual(sum(app.listing_history("all").data[0].y), 4)
            self.assertEqual(sum(app.listing_history(90).data[0].y), 1)

    def test_patterns(self):
        dates = pd.to_datetime(["2025-01-01", "2025-01-01", "2025-01-01", None])
        df = pd.DataFrame({"posted_date": dates, "deadline": dates + pd.to_timedelta([0, 7, -1, 10], unit="D"),
                           "employment_type": ["Full-time", "Full time", "EMPTY", None]})
        for frame in (df, df.iloc[:0]):
            labels = pd.Series(["A", "B", None, None], dtype="string").iloc[:len(frame)]
            cards, charts = app._market_patterns(frame, labels, labels)
            if frame.empty:
                self.assertIn("Unavailable", str(cards))
                self.assertIn("No usable data", str(charts))
            else:
                self.assertIn("2 tied", str(cards))
                self.assertIn("3.5 days", str(cards))
                self.assertEqual([sum(panel.children[-1].figure.data[0].x) for panel in charts.children], [3, 2, 2])

    def test_directory_and_temporal_status(self):
        candidates = app.read_registry('candidates')
        self.assertEqual(len({r['host'].removeprefix('www.') for r in candidates}),len(candidates))
        checks = {r['host'] for r in app.read_registry('discovery')}
        self.assertEqual(checks,{r['host'] for r in candidates + app.read_registry('portals')})
        data = pd.DataFrame([{'source':'bk','started_at':'2026-12-01T04:10Z',
                              'status':'failed','error_message':'HTTP 403'},
                             {'source':'reg','started_at':'2026-12-01T04:12Z',
                              'status':'completed','jobs_found':0,'jobs_new':0}])
        from unittest.mock import MagicMock
        with patch.object(app,'_get_engine',return_value=MagicMock()), \
             patch.object(app.pd,'read_sql',return_value=data), \
             patch.object(app,'get_jobs_data',return_value=pd.DataFrame()), \
             patch.object(app,'visible_listings',return_value=pd.DataFrame({'source':['reg']})):
            rows = {r['Source']:r for r in app.source_rows()}
            self.assertEqual(rows['Bank of Kigali']['Latest record'],'Restricted')
            self.assertIsNone(rows['Bank of Kigali']['Found'])
            self.assertEqual(rows['Rwanda Energy Group']['Latest record'],'No matches')
            self.assertEqual(rows['Rwanda Energy Group']['Visible'],1)
            self.assertIn('Source coverage',str(app.source_page()))

    def test_skills_panel(self):
        frame = pd.DataFrame({'skills':[['sql','python'],[],['sql']]})
        bars = app.skills_panel(frame).children[-1].figure.data[0]
        self.assertEqual(dict(zip(bars.y,bars.x)),{'SQL':2,'Python':1})
        self.assertIn("No usable data",str(app.skills_panel(frame.iloc[:0])))

    def test_applicant_links(self):
        self.assertEqual(app.public_board(app.FEEDS['airalo']),'https://jobs.lever.co/airalo')
        self.assertEqual(app.public_board(app.FEEDS['alxafrica']),'https://job-boards.greenhouse.io/alxafrica')
        self.assertNotIn('/api/',app.public_board(app.FEEDS['iita']))

    def test_source_options_include_zero_and_failed(self):
        with patch.object(app,'latest_runs',return_value={
                'busara':{'status':'completed'},'bk':{'status':'failed'},
                'bpr':{'status':'failed','error_message':'HTTP 403'}}):
            options=app.source_options({'agl':10})
        labels={o['value']:o['label'] for o in options}
        self.assertEqual(set(labels),set(app.SOURCE_LABELS))
        self.assertEqual(options[0]['value'],'agl')
        self.assertEqual(labels['busara'],'Busara (0)')
        self.assertIn('Restricted',labels['bpr'])
        self.assertIn('Check failed',labels['bk'])
        self.assertFalse(any(o.get('disabled') for o in options))


class InboxTests(unittest.TestCase):
    def test_inbox_matches_and_new(self):
        now = pd.Timestamp.now('UTC')
        base = dict(title='Data analyst',company='Example',category='Employment',sector='IT',
                    district='Kigali',location_raw='Rwanda',deadline=pd.NaT,is_active=True,
                    days_to_deadline=float('nan'),source_url='https://example.com/1',
                    scraped_at=now.tz_localize(None))
        frame = pd.DataFrame([base,base,dict(base,source_url='https://example.com/2',
            scraped_at=base['scraped_at']-pd.Timedelta(days=3)),dict(base,title='Officer'),
            dict(base,source_url='javascript:invalid'),dict(base,is_active=False)])
        prefs = dict(types=['Employment'],keywords=['Data'],locations=['Kigali'],sectors=['IT'])
        with patch.object(app,'get_jobs_data',return_value=frame):
            result = app.account_inbox(prefs,now-pd.Timedelta(days=1))
            self.assertEqual((result['total'],result['new']),(2,1))
            self.assertEqual(app.account_inbox(dict(prefs,locations=['Huye']),now)['total'],0)
