import unittest
import pandas as pd
from collection_checks import due, audit


class CollectionChecks(unittest.TestCase):
    def test_routing(self):
        for kind in ['Employer','Portal']:
            for failed in [set(), {'site'}]:
                batches = [b for b in ('Employer','Portal','retry') if due('site',kind,b,failed)]
                self.assertEqual(batches, ['retry' if failed else kind])
                self.assertTrue(due('site',kind,'all',failed))

    def test_quality(self):
        row = dict(title='Accountant', company='Firm', district='Kigali', source='board',
                   deadline='2026-02-01', posted_date='2026-03-01', education_level='',
                   employment_type='', sector='', source_url='https://example.org/job', is_active=True)
        frame = pd.DataFrame([row,dict(row,source='employer'),dict(row,title='',source_url='')])
        result = audit(frame,{'employer'})
        self.assertEqual(result['cross-source duplicates'],1)
        self.assertEqual(result['repeated URLs'],1)
        self.assertEqual(result['missing titles'],1)
        self.assertEqual(result['invalid links'],1)
        self.assertEqual(result['deadline before posting'],3)
        self.assertEqual(len(frame),3)

    def test_reviewed(self):
        from quality import reviewed
        row = dict(title='Analyst job at Example Ltd',company='',source='portal',district='Kigali',
                   deadline='2026-06-01',posted_date='2026-02-01',education_level='',employment_type='',
                   sector='',source_url='https://example.org/job',is_active=True)
        raw = pd.DataFrame([row,row,dict(row,title='Analyst',source='bk',deadline='2026-01-01'),
                            dict(row,title='Other',source_url='https://example.org/other')])
        result = reviewed(raw,{'bk':'Bank of Kigali'})
        self.assertEqual(list(result.company),['Example Ltd','Bank of Kigali',''])
        self.assertFalse(result.loc[2,'is_active'])
        self.assertTrue(pd.isna(result.loc[2,'deadline']))
        self.assertEqual(raw.loc[2,'deadline'],'2026-01-01')

    def test_evidence(self):
        from quality import named_employer, stated_deadline
        self.assertEqual(named_employer('Apply Now Organization: WASAC Entity: WASAC Group'),'WASAC')
        self.assertEqual(named_employer('Funded by WASAC'), '')
        self.assertEqual(str(stated_deadline('Application deadline: 22 March 2026').date()),'2026-03-22')
        self.assertTrue(pd.isna(stated_deadline('Deadline: 12 May 2026. Closing date: 16 May 2026')))
