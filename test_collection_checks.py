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
