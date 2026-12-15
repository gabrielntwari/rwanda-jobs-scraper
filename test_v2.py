import unittest
import pandas as pd
from flask import Flask
from quality import standardize
from v2_api import register


def sample():
    return standardize(pd.DataFrame([dict(title=t, employment_type="Internship",
        sector="NGO", district="Kirehe", company="Dove Rwanda", education_level="Master's",
        source='jir', source_url='https://example.org/jobs', description='PRIVATE',
        scraped_at=pd.Timestamp('2026-12-14'), deadline=pd.NaT)
        for t in ['Itangazo Ryo Gupiganira Isoko Ryo Kugura Ingurube',
                  'Itangazo ryo Gutanga Isoko ryo Kugurira Abana 269 Amakoti',
                  'Accounting internship']]))


app = Flask(__name__)
register(app, sample, lambda df: df.iloc[:2], lambda df: df,
         {'jir':'JobInRwanda','empty':'Zero'},lambda:[{'Source':'Zero','Visible':0}])


class TestV2(unittest.TestCase):
    def test_public_fields(self):
        client = app.test_client()
        jobs = client.get('/v2/api/jobs').json
        self.assertEqual([r['category'] for r in jobs['rows']], ['Tender']*2)
        self.assertNotIn('PRIVATE', str(jobs))
        self.assertIn('Zero',jobs['boards'])
        self.assertEqual(len(client.get('/v2/api/insights').json['rows']),3)
        self.assertEqual(sample().education_level.tolist(),['','',"Master’s"])


if __name__ == '__main__':
    app.run(port=8511)
