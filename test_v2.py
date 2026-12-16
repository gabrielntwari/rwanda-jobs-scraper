import unittest
import pandas as pd
from flask import Flask
from quality import standardize
from v2_api import register


def sample():
    return standardize(pd.DataFrame([dict(title=t, employment_type="Internship",
        experience_years="3+", sector="NGO", district="Kirehe", company="Dove Rwanda", education_level="Master's",
        source='jir', source_url='https://example.org/jobs', description='PRIVATE',
        scraped_at=pd.Timestamp('2026-12-14'), deadline=pd.NaT)
        for t in ['Itangazo Ryo Gupiganira Isoko Ryo Kugura Ingurube',
                  'Itangazo ryo Gutanga Isoko ryo Kugurira Abana 269 Amakoti',
                  'Accounting internship']]))


app = Flask(__name__)
register(app, sample, lambda df: df.iloc[:2], lambda df: df,
         {'jir':'JobInRwanda','empty':'Zero'},lambda:[{'Source':'Zero','Visible':0}])


class TestV2(unittest.TestCase):
    def test_month_boundary(self):
        from quality import recent_undated
        frame = pd.DataFrame(dict(posted_date=pd.to_datetime(['2026-01-31','2026-02-01',None]),
                                  scraped_at=pd.to_datetime(['2026-02-20','2026-02-20','2026-01-31 23:00'],format='mixed')))
        self.assertEqual(recent_undated(frame,pd.Timestamp('2026-02-28')).tolist(), [False, True, True])
        self.assertFalse(recent_undated(frame,pd.Timestamp('2026-03-01')).any())

    def test_public_fields(self):
        client = app.test_client()
        jobs = client.get('/v2/api/jobs').json
        self.assertEqual([r['category'] for r in jobs['rows']], ['Tender']*2)
        self.assertNotIn('PRIVATE', str(jobs))
        self.assertEqual(client.get('/v2/api/archive').status_code,403)
        archive = client.get('/v2/api/archive',environ_overrides={'rj.internal_export':True}).json['rows']
        self.assertEqual([r['title'] for r in archive], ['Accounting internship'])
        self.assertEqual(archive[0]['experience'], '3+')
        self.assertNotIn('PRIVATE',str(archive))
        self.assertIn('Zero',jobs['boards'])
        self.assertEqual(len(client.get('/v2/api/insights',environ_overrides={'rj.internal_export':True}).json['rows']),3)
        self.assertEqual(sample().education_level.tolist(),['','',"Master’s"])


if __name__ == '__main__':
    app.run(port=8511)
