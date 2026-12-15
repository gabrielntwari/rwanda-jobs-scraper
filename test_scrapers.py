import unittest
from unittest.mock import Mock
from bs4 import BeautifulSoup
import run_all_5_scrapers as runner


class ScraperTests(unittest.TestCase):
    def test_internship_keywords(self):
        from scrapers.jobinrwanda_scraper import infer_field, EMPLOYMENT_TYPE_KEYWORDS as contracts
        self.assertIsNone(infer_field("international internet attachment", contracts))
        self.assertEqual(infer_field("Marketing internship", contracts), "Internship")

    def test_jobskazi_feed(self):
        scraper = runner.JobsKaziScraper(request_delay=0)
        xml = b"""<rss xmlns:job_listing="urn:job"><channel><item>
          <title>Protection Officer</title><link>https://rw.jobskazi.com/job/officer/</link>
          <pubDate>Tue, 01 Dec 2026 09:41:23 +0000</pubDate>
          <job_listing:company>UNHCR</job_listing:company>
          <job_listing:location>Kigali (Rwanda)</job_listing:location>
          <job_listing:job_type>Contract, Full Time</job_listing:job_type>
        </item></channel></rss>"""
        scraper.session.get = Mock(side_effect=[Mock(content=b"<html/>",headers={}), Mock(content=xml)])
        stub, = scraper._get_stubs_via_rss()
        record = scraper._build_record(stub, {"posted_date_raw":"posted 2 weeks ago"})
        self.assertEqual(record["company"], "UNHCR")
        self.assertEqual(record["posted_date"], "on 01-12-2026")
        self.assertEqual(record["employment_type"], "Full-time")
        self.assertFalse(record["deadline"])

    def test_jobnziza_homepage(self):
        scraper = runner.JobNzizaScraper()
        page = BeautifulSoup("""
            <article class="job-card">
              <a href="/read_job_post/audit"><div class="job-title">Statutory Audit</div></a>
              <div class="job-company">International Alert</div>
              Published: 15/12/2026 Deadline: 22/12/2026
              <div class="badges"><span class="badge"> tender </span></div>
            </article>""", "html.parser")
        scraper._get = Mock(return_value=page)
        stub, = scraper._get_all_stubs()
        self.assertEqual(stub["category"], "tender")
        record = scraper._build_record(stub, {})
        self.assertEqual(record["sector"], "Tender")
        self.assertEqual(record["deadline"], "on 22-12-2026")
        sidebar = BeautifulSoup('<a href="/read_job_post?slug=unrelated">Featured</a>', "html.parser")
        self.assertEqual(scraper._parse_listing_page(sidebar, "volunteer"), [])
        scraper._get = Mock(return_value=None)
        with self.assertRaises(RuntimeError):
            scraper._get_all_stubs()

    def test_jobnziza(self):
        scraper = runner.JobNzizaScraper()
        page = BeautifulSoup("""
            <article class="job-card">
              <a href="/read_job_post/manager">Manager</a>
              <div class="job-company">Example</div>
              <div class="job-location">📍 Kigali</div>
              Published:                             11/12/2026 Deadline: 19/02/2027
            </article>
            <a href="/read_job_post/featured">Unrelated</a>
        """, "html.parser")
        stub, = scraper._parse_listing_page(page, "job")
        self.assertEqual(stub["company"], "Example")
        self.assertEqual(stub["location_raw"], "Kigali")
        self.assertEqual(stub["posted_date"], "on 11-12-2026")
        scraper._get = Mock(return_value=BeautifulSoup("""
            <div class="modal"><h4>CV promotion</h4><h5>Price</h5></div>
            <div class="job-header-content"><h1>Manager</h1><h2>Example</h2></div>
            <div class="job-text"><div class="job-label">Deadline</div>
            <div class="job-value">19/02/2027 12:00</div></div>
            <div class="job-box"><h5>Job Description</h5><div>Manage projects</div></div>
        """, "html.parser"))
        record = scraper._build_record(stub, scraper._parse_job_detail(stub["source_url"]))
        self.assertEqual(record["title"], "Manager")
        self.assertEqual(record["company"], "Example")
        self.assertEqual(record["description"], "Manage projects")
        self.assertEqual(record["deadline"], "on 19-02-2027")

    def test_unreachable_listings(self):
        for cls, method in [(runner.NewTimesScraper, "collect_stubs"),
                            (runner.MucuruziScraper, "_collect_all_post_urls")]:
            with self.subTest(source=cls.__name__):
                scraper = cls.__new__(cls)
                scraper.max_archive_pages = 1
                scraper._sitemap_jobs = Mock(return_value=[])
                scraper._get = Mock(return_value=None)
                with self.assertRaises(RuntimeError):
                    getattr(scraper, method)()
                scraper._get.return_value = BeautifulSoup("<main></main>", "html.parser")
                self.assertFalse(getattr(scraper, method)())

    def test_missing_driver(self):
        scraper = runner.MifotraScraper()
        scraper._public_jobs = Mock(side_effect=ValueError("invalid response"))
        scraper._start_driver = Mock(return_value=None)
        with self.assertRaisesRegex(RuntimeError, "driver"):
            scraper.scrape()

    def test_newtimes_homepage(self):
        scraper = runner.NewTimesScraper()
        scraper._get = Mock(side_effect=[None, None, BeautifulSoup("""
          <li class="job-listing"><a class="jobList-title" href="/jobs/12-editor">Editor</a>
          <ul class="jobList-introMeta"><li>Daily | Published on 11-12-2026 | Deadline 21-12-2026</li>
          <li>Kigali</li></ul></li>""", "html.parser")])
        scraper._parse_detail = Mock(return_value={})
        row = scraper.scrape().iloc[0]
        self.assertEqual((row.title, row.company, row.deadline), ("Editor", "Daily", "2026-12-21"))

    def test_mifotra_public_feed(self):
        import zlib
        from unittest.mock import patch
        data = zlib.compress(b'[{"id":123,"positionName":"Officer","entityName":"Ministry","closingDate":"2026-12-17T00:00:00Z"}]')
        with patch("mifotra_scraper.requests.get") as get:
            get.return_value.json.return_value = {"_data_": {str(i): v for i,v in enumerate(data)}}
            row = runner.MifotraScraper().scrape().iloc[0]
            self.assertEqual((row.title, row.source_job_id, row.deadline), ("Officer", "123", "2026-12-17"))

    def test_mucuruzi_rss_without_detail(self):
        scraper = runner.MucuruziScraper()
        feed = BeautifulSoup("""
          <rss><channel><item><title>Editor at Daily: (Deadline 21 Dec 2026)</title>
          <link>https://mucuruzi.com/editor-at-daily/</link><category>Job</category>
          <description>Editing articles</description></item></channel></rss>""", "xml")
        scraper._get = Mock(side_effect=lambda url: feed if url.endswith("/feed/") else None)
        row = scraper.scrape().iloc[0]
        self.assertEqual((row.title, row.company, row.description), ("Editor", "Daily", "Editing articles"))

    def test_mucuruzi_home(self):
        scraper = runner.MucuruziScraper()
        home = BeautifulSoup('<article><h2 class="entry-title"><a href="/editor/">Editor at Daily (Deadline 21 Dec 2026)</a></h2></article>', "html.parser")
        scraper._get = Mock(side_effect=lambda url: home if url == "https://mucuruzi.com/" else None)
        self.assertEqual(scraper._collect_all_post_urls(), {"https://mucuruzi.com/editor/"})

    def test_newtimes_sitemap_fallback(self):
        x = runner.NewTimesScraper()
        x._get = Mock(return_value=None)
        host = "https://jobs.newtimes.co.rw"
        index = Mock(content=f"<sitemapindex><loc>{host}/sitemaps/jobs/list.xml</loc></sitemapindex>".encode())
        page = Mock(content=f"<urlset><loc>{host}/jobs/123-editor</loc><loc>https://example.org/jobs/100-other</loc></urlset>".encode())
        x.session.get = Mock(side_effect=[index, page])
        x._parse_detail = Mock(return_value={"title_detail": "Editor"})
        result = x.scrape()
        self.assertEqual(result.source_url.tolist(), [host + "/jobs/123-editor"])
        self.assertEqual(result.title.tolist(), ["Editor"])

class RecoveryTests(unittest.TestCase):
    def test_direct_directory(self):
        scraper = runner.JobScraper()
        scraper._get = Mock(return_value=None)
        self.assertEqual(scraper._get_category_links(), [scraper.BASE_URL + "/jobs/all"])

    def test_index_only(self):
        scraper = runner.NewTimesScraper()
        base = "https://jobs.newtimes.co.rw/jobs/123-editor-at-example-published-on-11-12-2026-deadline-"
        scraper.collect_stubs = Mock(return_value=[
            {"source_url": base + date, "from_index": True}
            for date in ("20-12-2026", "31-11-2026", "10-12-2026", "31-1-22026")])
        scraper._parse_detail = Mock(return_value={})
        result = scraper.scrape()
        self.assertEqual(result.title.tolist(), ["Editor"])
        self.assertEqual(result.company.tolist(), ["Example"])
        self.assertEqual(str(result.deadline.iloc[0])[:10], "2026-12-20")
