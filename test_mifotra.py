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
