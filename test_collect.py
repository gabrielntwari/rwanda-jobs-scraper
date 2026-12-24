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
        self.assertEqual(parse(feeds['iskr'],page)[0]['title'],'Auditor')

    def test_portal(self):
        page = '<div class="job"><a href="/jobs/detail/1">Officer</a><a href="/organizations/A">Agency</a> Kigali Closes 2 Jan 2027</div>'
        row = parse(feeds['unjobnet'],page)[0]
        self.assertEqual((row['company'],row['deadline']),('Agency','2027-01-02'))

    def test_unjobnet_original_date_and_basic_requirements(self):
        from collect import unjobnet_details
        row = dict(source_url='https://www.unjobnet.org/jobs/detail/example-123',posted_date='',deadline='')
        job = dict(identifier={'value':'123'},datePosted='2026-09-30T15:19:01-04:00',
                   validThrough='2026-12-29',description='Basic Requirements 6+ years relevant experience. Additional Qualifications 4 years of experience.')
        job['@type']='JobPosting'
        html = ('<a title="Area of work" href="/jobs/areas-of-work/mel">Monitoring, Evaluation and Learning</a>'
                '<script type="application/ld+json">'+json.dumps(job)+'</script>Closes 15 Dec 2026')
        self.assertTrue(unjobnet_details(row,html))
        self.assertEqual((row['posted_date'],row['deadline'],row['experience_years']),('2026-09-30','','6+'))
        self.assertEqual(row['sector'],'Monitoring, Evaluation and Learning')
        self.assertFalse(unjobnet_details(row,html.replace('123','999')))

    def test_search_fallback_not_local(self):
        fallback = 'There are currently no open positions matching "Rwanda". <tr class="data-row"><td><a class="jobTitle-link" href="/job/1">Admin</a><span class="jobLocation">Kenya</span></td></tr>'
        self.assertEqual(parse(feeds['plan'],fallback),[])

    def test_inline_distinct(self):
        body = '<h3>IT Intern</h3><h4>Kigali, Rwanda</h4><h3>Designer</h3><h4>Kigali, Rwanda</h4>'
        self.assertEqual(len(parse(feeds['unitech'],body)),2)

    def test_bamboo_public_detail(self):
        from collect import bamboo_details
        url='https://sparkmicrogrants.bamboohr.com/careers/180'
        row=dict(source_url=url,deadline='')
        job=dict(jobOpeningShareUrl=url,jobOpeningStatus='Open',datePosted='2026-10-05',
                 description='<p>Minimum of 7 years’ experience in database management systems.</p><p>Closing date for applications: On a rolling basis.</p>')
        def parse_detail():
            return bamboo_details(row,json.dumps(dict(result=dict(jobOpening=job))))
        self.assertTrue(parse_detail())
        self.assertEqual((row['experience_years'],row['posted_date'],row['deadline']),('7+','2026-10-05',''))
        job.update(description="At least 4 years of work experience. Closing date for applications: 31 January 2027")
        self.assertTrue(parse_detail())
        self.assertEqual((row['experience_years'],row['deadline']),('4+','2027-01-31'))
        job.update(jobOpeningShareUrl=url+'1')
        self.assertFalse(parse_detail())

    def test_bamboo(self):
        jobs = [{'id':1,'jobOpeningName':'Engineer','location':{'city':'Kigali'}},
                {'id':2,'jobOpeningName':'Manager','location':{'city':'Accra'}}]
        rows = parse(feeds['awf'],json.dumps({'result':jobs,'meta':{'totalCount':2}}))
        self.assertEqual([r['title'] for r in rows],['Engineer'])

    def test_ngo_location(self):
        item = '<article class="noo_job job_location-rwanda"><h2 class="loop-item-title"><a href="/job/1">Officer</a></h2><span class="job-company">Agency</span><time datetime="2026-12-12">December 12, 2026 - January 10, 2027</time></article>'
        rows = parse(feeds['ngojobsafrica'],item+item.replace('job_location-rwanda','job_location-kenya'))
        self.assertEqual([r['deadline'] for r in rows],['2027-01-10'])

    def test_rightseat(self):
        from rightseat import listings
        feed = feeds['rightseat']
        base = feed['url']
        def card(key,title,location=''):
            return f'<article class="job-card"><div class="title-wrap"><a href="/jobs/{key}">{title}</a></div>Apply now {location} Refer</article>'
        first = card('1','WASAC - Analyst')+'<a href="?page=2">Next</a>'
        second = card('1','WASAC - Analyst')+card('2','RAIA-Lead','Kigali, Rwanda')+card('3','Other','Nairobi')
        def read(url):
            if url==base:
                return first
            if url==base+'?page=2':
                return second
            if url.endswith('/1'):
                return '<script type="application/ld+json">{"@type":"JobPosting","description":"Apply not later than 31December 2026.","validThrough":"2027-01-12"}</script>'
            raise PermissionError('HTTP 429')
        rows = parse(feed,listings(base,read))
        self.assertEqual([(r['company'],r['title'],r['deadline']) for r in rows],
                         [('WASAC','Analyst','2026-12-31'),('RAIA','Lead','')])
        visited = []
        def tracked(url):
            visited.append(url)
            return read(url)
        listings(base,tracked,{base+'jobs/1'})
        self.assertNotIn(base+'jobs/1',visited)
        self.assertIn(base+'jobs/2',visited)


class PrivateEmployers(unittest.TestCase):
    def test_review_pages(self):
        from survey import watch_pages
        urls = [url for _, url in watch_pages()]
        self.assertEqual(len(urls),len(set(urls)))
        self.assertTrue(all(r['careers'] in urls for r in records('employer_links') if r['careers']))

    def test_prime_closed(self):
        card = '<tr><td><a href="/careers/available-positions/hr">HR</a></td><td>HQ</td><td>January 01, 2020 - May 09, 2099</td></tr>'
        self.assertEqual(parse(feeds['primeinsurance'],card)[0]['deadline'],'2099-05-09')
        self.assertEqual(parse(feeds['primeinsurance'],card.replace('</td></tr>',' Closed</td></tr>')),[])

    def test_icims_requirements(self):
        from collect import icims_details
        url = 'https://careers-chai.icims.com/jobs/123/analyst/job'
        html = '<div class="iCIMS_InfoMsg_Job">5–8 years of professional experience. The deadline for applications is <b>October 12, 2026</b>.</div>'
        with patch('collect.read_page',return_value=(url,200,html,{})):
            row = icims_details([dict(source_url=url)],{})[0]
        self.assertEqual(row['experience_years'],'5–8')
        self.assertEqual(row['deadline'],'2026-10-12')

    def test_chai(self):
        card = '<li class="iCIMS_JobCardItem"><div class="title"><a href="/jobs/1">Descriptive Job Title Analyst</a></div><dt>Primary Job Location : Country</dt><dd>Rwanda</dd></li>'
        self.assertEqual(parse(feeds['chaiglobal'],card)[0]['title'],'Analyst')
        self.assertEqual(parse(feeds['chaiglobal'],card.replace('Rwanda','Kenya')),[])

    def test_singita_country(self):
        card = '<a href="/career/guide/"><h2>Guide</h2><p>Volcanoes National Park - Rwanda</p></a>'
        self.assertEqual(parse(feeds['singita'],card)[0]['title'],'Guide')
        self.assertEqual(parse(feeds['singita'],card.replace('Rwanda','Tanzania')),[])

    def test_jobvite_locations(self):
        card = '<tr><td class="jv-job-list-name"><a href="/pih/job/123">Radiologist</a></td><td class="jv-job-list-location">Burera, Rwanda</td></tr>'
        self.assertEqual(parse(feeds['pih'],card)[0]['title'],'Radiologist')
        self.assertEqual(parse(feeds['pih'],card.replace('Burera, Rwanda','Kenya')),[])
        with self.assertRaises(ValueError):
            parse(feeds['pih'],'Please sign in')

    def test_fallback_only_for_timeout(self):
        from collect import collect, ConnectTimeoutError
        closed = b'<table><tr><td><a href="/careers/available-positions/hr">HR</a></td><td>HQ</td><td>Closed</td></tr></table>'
        with patch('collect.read_page',side_effect=[ConnectTimeoutError(),('https://prime.rw/careers/available-positions',200,closed,{})]) as get:
            self.assertEqual(collect(feeds['primeinsurance']),[])
            self.assertEqual(get.call_count,2)
        with patch('collect.read_page',side_effect=PermissionError('robots policy')) as get:
            with self.assertRaises(PermissionError):
                collect(feeds['primeinsurance'])
            self.assertEqual(get.call_count,1)

class AkaziKoseTests(unittest.TestCase):
    def test_screening(self):
        from datetime import date
        from akazikose import parse_page, matches
        card = """<a href="/advert/nurse"><p>Med-X Imaging Medical Center Ltd</p>
        <h3>Nurse at Med-X Imaging Medical Center Ltd</h3><span>Published: 12-12-2026</span>
        <span>Deadline: 08-01-2027</span><span>Location: BURERA</span>
        <span>Experience: 3+ Years</span></a>"""
        def read(html):
            return parse_page(html,'jobs',date(2026,12,15))[0]
        row, = read(card)
        self.assertEqual((row['title'],row['district'],row['deadline']),('Nurse','Burera','2027-01-08'))
        self.assertTrue(matches(row,[('other','Nurse','Med X Imaging Medical Center',date(2027,1,8))]))
        self.assertFalse(matches(row,[('other','Nurse','Another Hospital',date(2027,1,8))]))
        self.assertFalse(matches(row,[('other','Nurse',row['company'],date(2027,2,8))]))
        for change in ('08-01-2015','20-11-2030','14-12-2026','Unknown'):
            self.assertEqual(read(card.replace('08-01-2027',change)),[])
        self.assertEqual(read(card.replace('BURERA','Nairobi')),[])
        with self.assertRaises(ValueError):
            read(card.replace('/advert/','https://example.org/advert/'))

class BankRoles(unittest.TestCase):
    def test_deadlines(self):
        role = dict(position='Loan Officer',jobDetails=dict(applicationDeadline='February 26, 2025',howToApply='Email HR'))
        data = lambda: json.dumps(dict(data=[dict(attributes=role)]))
        self.assertEqual(parse(feeds['bk'],data()),[])
        role['jobDetails']['applicationDeadline']='February 26, 2099'
        row, = parse(feeds['bk'],data())
        self.assertEqual(row['deadline'],'2099-02-26')
        self.assertIn('Loan%20Officer',row['source_url'])
        self.assertIn('Email HR',row['description'])
        with self.assertRaises(ValueError):
            parse(feeds['bk'],'{}')

class MtnOfficial(unittest.TestCase):
    def test_mtn_live(self):
        job=dict(jobId='JOB123',positionTitle='Engineer',organisationName='Example',
                 applicationStartDate='2020-01-01T22:00:00Z',applicationDeadline='2099-01-03T21:59:59Z',
                 audience='public',isActive=True,experience='<p>3 years of experience</p>')
        def read(*jobs):
            return parse(feeds['mtn'],json.dumps(dict(data=jobs)))
        row,=read(job,job)
        self.assertEqual(row['posted_date'],'2020-01-02')
        self.assertEqual(row['source_url'],'https://careers.mtn.co.rw/jobs/JOB123')
        self.assertEqual(row['experience_years'],'3')
        for change in [dict(audience='internal'),dict(isActive=False),dict(acceptingApplications=False),
                       dict(applicationDeadline='2021-02-01'),dict(applicationStartDate='2099-01-01')]:
            self.assertEqual(read(dict(job,**change)),[])
        with self.assertRaises(ValueError):
            read(dict(job,jobId='../bad'))
        with self.assertRaises(ValueError):
            parse(feeds['mtn'],'{}')

    def test_mtn_requirements(self):
        from collect import mtn_experience
        from quality import industry,job_function
        self.assertEqual(industry('Mobile Money Rwanda LTD'),'Financial services')
        self.assertEqual(job_function('Engineer, Software Development'),'Software Engineering')
        self.assertEqual(job_function('Manager, IT Service Management'),'IT')
        self.assertEqual(mtn_experience("7+ years' IT operations or infrastructure experience, with 3+ years in a leadership role."),'7+')
        self.assertEqual(mtn_experience("5+ years’ professional software development experience."),'5+')
        self.assertEqual(mtn_experience('Experience in 24/7 operations.'),'')

class PublicBoardChanges(unittest.TestCase):
    def test_bnr(self):
        job=dict(id=325,title='Economist',application_deadline='2099-01-01')
        self.assertEqual(parse(feeds['bnr'],json.dumps(dict(status=200,data=[job])))[0]['source_url'],
                         'https://e-recruitment.bnr.rw/job-description/325')
        self.assertEqual(parse(feeds['bnr'],'{"status":200,"data":[]}'),[])
        with self.assertRaises(ValueError):
            parse(feeds['bnr'],'{"status":403,"data":[]}')
    def test_deel(self):
        slug=feeds['girleffect']['url'].split('/')[-1]
        def page(jobs):
            value=json.dumps(dict(jobPostings=jobs,orgSlug=slug),separators=(',',':'))
            return '<script>self.__next_f.push('+json.dumps([1,value])+')</script>'
        self.assertEqual(parse(feeds['girleffect'],page([])),[])
        with self.assertRaises(ValueError):
            parse(feeds['girleffect'],'Loading')
        self.assertEqual(parse(feeds['girleffect'],page([dict(title='Lead',location='Kigali',url='/job/123')]))[0]['title'],'Lead')
    def test_odoo(self):
        card='<a href="/jobs/brand-ambassador-55"><h3>Brand Ambassador</h3>Apply Before:&nbsp;27 December 2099 Kigali</a>'
        self.assertEqual(parse(feeds['acgroup'],card)[0]['deadline'],'2099-12-27')
        self.assertEqual(parse(feeds['acgroup'],card.replace('2099','2020')),[])
    def test_reliefweb(self):
        card='<article><a href="/jobs?advanced-search=%28C198%29">Rwanda</a><a href="/job/123/test">Lead</a><a href="/jobs?advanced-search=%28S4329%29">Org</a>Closing date 7 Jan 2099</article>'
        rows=parse(feeds['reliefweb'],card+card.replace('C198','C099').replace('/123/','/124/'))
        self.assertEqual([(r['title'],r['company'],r['deadline']) for r in rows],[('Lead','Org','2099-01-07')])
