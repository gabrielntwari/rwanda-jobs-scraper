import unittest
from unittest.mock import patch
import requests
from verify_adverts import check


class AdvertTests(unittest.TestCase):
    @patch('verify_adverts.requests.get')
    def test_only_confirm_explicit_closure(self, get):
        url = 'https://www.jobinrwanda.com/index.php/job/customer-care-officer-19'
        page = get.return_value
        page.status_code = 200
        page.headers = {'Content-Type':'text/html; charset=UTF-8'}
        page.text = '<p class="card-text h5">The advert you are trying to view has expired.</p>'
        self.assertIs(check(url), True)
        page.status_code = 403
        self.assertIs(check(url), True)
        page.text = "Access denied"
        self.assertIsNone(check(url))
        page.status_code = 200
        page.text = '<p>Applications close today.</p>'
        self.assertIs(check(url), False)
        get.side_effect = requests.Timeout()
        self.assertIsNone(check(url))
        get.reset_mock()
        self.assertIsNone(check('https://example.org/job/foo'))
        get.assert_not_called()

    @patch('verify_adverts.requests.get')
    def test_un_talent_explicit_closure(self,get):
        url='https://untalent.org/jobs/internal-auditor-14'
        page=get.return_value
        page.headers={'Content-Type':'text/html'}
        page.status_code=200
        page.text='This opening is not available anymore.  Do not try to apply for this job.'
        self.assertTrue(check(url))
        page.text='Similar jobs'
        self.assertIsNone(check(url))
        page.text='Open application form'
        self.assertFalse(check(url))
        page.status_code=403
        self.assertIsNone(check(url))

    def test_old_check_cannot_close_reused_url(self):
        from datetime import datetime, timezone, timedelta
        from verify_adverts import previously_confirmed
        checked=datetime.now(timezone.utc)-timedelta(days=2)
        row=dict(source_url='https://untalent.org/jobs/example',scraped_at=checked-timedelta(days=1))
        checks={row['source_url']:checked}
        self.assertTrue(previously_confirmed(row,checks))
        self.assertFalse(previously_confirmed(dict(row,scraped_at=checked+timedelta(days=1)),checks))

class RepostTests(unittest.TestCase):
    @patch('verify_adverts.requests.get')
    def test_mtn(self,get):
        page=get.return_value
        page.headers={'Content-Type':'text/html'}
        page.status_code=200
        url='https://www.job-rwanda.com/jobs/it/security-job-at-mtn-rwanda-123/'
        page.content=b'Jobs at: MTN Rwanda Deadline of this Job: Thursday, December 17 2020'
        self.assertTrue(check(url))
        page.content=b'JOB DETAILS: Other '+page.content
        self.assertIsNone(check(url))
