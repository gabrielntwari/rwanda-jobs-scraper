import json
import unittest
from unittest.mock import patch
from collect import parse, records, day
from discover import links, public_ip

feeds = {f['key']:f for f in records('feeds')}


class TestCollection(unittest.TestCase):
    def test_relevant_only(self):
        def job(city,link):
            return dict(location={'name':city},title='Analyst',absolute_url=link)
        url = 'https://oneacrefund.org/vacancies/?gh_jid=101'
        data = json.dumps(dict(jobs=[job('Nairobi',url+'2'),job('Rwanda',url),
                    job('Kigali','https://other.org'),job('Kigali',url)]))
        self.assertEqual([r['source_url'] for r in parse(feeds['oneacrefund'],data)],[url])

    def test_empty_is_explicit(self):
        self.assertEqual(parse(feeds['reg'],'No published job notices matched your filters.'),[])
        with self.assertRaises(ValueError):
            parse(feeds['reg'],'Please sign in')
        self.assertEqual(day('2026-02-31'),'')

    def test_discovery(self):
        self.assertEqual(links('<a href="/careers">Jobs</a><a href="https://other.org">Jobs</a>',
                             'https://sample.org/'),['https://sample.org/careers'])
        with patch('socket.getaddrinfo',return_value=[(0,0,0,0,('127.0.0.1',443))]):
            with self.assertRaises(ValueError):
                public_ip('sample.org')

    def test_structured(self):
        page = '<script type="application/ld+json">{"@graph":[{"@type":"JobPosting","title":"Auditor","url":"/jobs/1","jobLocation":{"addressCountry":"RW"}}]}</script>'
        self.assertEqual(parse(feeds['bk'],page)[0]['title'],'Auditor')

    def test_portal(self):
        page = '<div class="job"><a href="/jobs/detail/1">Officer</a><a href="/organizations/A">Agency</a> Kigali Closes 2 Jan 2027</div>'
        row = parse(feeds['unjobnet'],page)[0]
        self.assertEqual((row['company'],row['deadline']),('Agency','2027-01-02'))
