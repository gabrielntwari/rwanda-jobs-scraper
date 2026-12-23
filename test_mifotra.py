import unittest
from scrapers.mifotra_profiles import required_years
from quality import industry, public_service_function


class PublicProfiles(unittest.TestCase):
    def test_alternative_requirements(self):
        def summary(*years):
            return required_years(None,[dict(yearsOfExperience=y) for y in years])
        self.assertEqual(summary(10,5,5,10),'5 or 10 years by qualification')
        self.assertEqual(summary(0,0),'0')
        self.assertEqual(summary(0,2),'0 or 2 years by qualification')
        self.assertEqual(summary(None),'')
        self.assertEqual(summary(),'')

    def test_management_subset(self):
        self.assertEqual(required_years('At least 12 years in legal practice, 7 of which at supervisory level.',[]),
                         '12+ years incl. 7 supervisory')
        self.assertEqual(required_years('Minimum 5 years of work experience in a relevant field.',[]),'5+')

    def test_classification(self):
        self.assertEqual(industry('Rwanda Agriculture and Animal Resources Development Board (RAB)'),'Agriculture')
        self.assertEqual(public_service_function('Plant Pathology Scientist'),'Plant pathology')
        self.assertEqual(public_service_function('Documentation and Archieves officer'),'Records & Archives')
        self.assertEqual(public_service_function('Land Registration Officer'),'Land administration')
        self.assertEqual(public_service_function('Veterinary Laboratory Technician'),'Veterinary services')

    def test_profile_links_for_existing_cards(self):
        import base64,json,pandas as pd
        from urllib.parse import parse_qs,urlsplit
        from quality import reviewed
        from scrapers.mifotra_profiles import profile_url
        root='https://recruitment.mifotra.gov.rw'
        base=dict(title='Storekeepers',company='RAB',source_url=root,source='mifotra',
                  employment_type='',sector='',district='',education_level='',deadline='2026-12-24',
                  posted_date='2026-12-16',is_active=True,experience_years='0')
        ids=['2612000181','2612000041']
        out=reviewed(pd.DataFrame([dict(base,source_job_id=i) for i in ids]),{})
        self.assertEqual(out.category.tolist(),['Employment','Employment'])
        for url,i in zip(out.source_url,ids):
            self.assertEqual(json.loads(base64.b64decode(parse_qs(urlsplit(url).query)['q'][0])),{'id':i})
        self.assertEqual(profile_url('3.VI'),root)
        self.assertEqual(profile_url(None),root)
