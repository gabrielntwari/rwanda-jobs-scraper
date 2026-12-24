import unittest
import pandas as pd
from collect import parse
from discover import records,redirect
from quality import area, category, consolidate, standardize, DISTRICTS
from survey import assess, targets


class QualityTests(unittest.TestCase):
    def test_jobnziza_alias(self):
        from quality import identity
        base = "https://jobnziza.com/read_job_post"
        self.assertEqual(identity(base + "?slug=grants-manager"), identity(base + "/grants-manager"))
        self.assertNotEqual(identity(base + "?slug=other"), identity(base + "/grants-manager"))
        self.assertEqual(category("Invitation for Submission of Quotations for Maintenance"), "Tender")

    def test_procurement_overrides_scraped_contract(self):
        for title in ["Itangazo Ryo Gupiganira Isoko Ryo Kugura Ingurube",
                      "Itangazo ryo Gutanga Isoko ryo Kugurira Abana 269 Amakoti y'imvura"]:
            self.assertEqual(category(title, "Internship"), "Tender")
        self.assertEqual(category("Procurement Officer", "Full time"), "Employment")

    def test_missing_sectors(self):
        from quality import enrich_details
        titles = ['Manager, Data Systems & IT','Compliance and data security analyst',
                  'Rwanda Data Audit Supervisor','Data and Reporting Analyst',
                  'Database Admnistrator','WASH GIS & Data Officer',
                  'Lead, Data Governance & AI Assurance','Project Lead','Data Engineer']
        frame=pd.DataFrame(dict(title=titles,company='Example',category='Employment',
                                source_url='',deadline=pd.NaT,sector=['']*8+['Agriculture']))
        enrich_details(frame)
        self.assertEqual(frame.sector.tolist(),['IT','Cybersecurity','Data Science & Analytics',
            'Data Science & Analytics','IT','Data Science & Analytics','Data Science & Analytics','','Agriculture'])
        self.assertEqual(frame.sector_basis.tolist(),['title']*7+['',''])

    def test_classification_and_detail_ranking(self):
        from quality import reviewed, industry, job_function
        self.assertEqual(industry('One Acre Fund (Tubura)'), 'Agriculture')
        self.assertEqual(industry('Bank of Kigali'), 'Banking')
        self.assertEqual(job_function('Rwanda Master Data and Integration Specialist (Fixed-term)'), 'Data Engineering')
        self.assertEqual(job_function('Staff Software Engineer, Infrastructure Data Engineering'), 'Data Engineering')
        self.assertEqual(job_function('Software Engineer'), 'Software Engineering')
        base=dict(company='One Acre Fund',title='Rwanda Data Audit Supervisor (Fixed-term)',
                  district='',employment_type='',education_level='',source='ngo',sector='',
                  posted_date=None,scraped_at='2026-12-14',deadline='2026-12-24',is_active=True,
                  source_url='https://a.example/1')
        richer=dict(base,source='jir',source_url='https://b.example/2',sector='Finance',
                    title=base['title'].replace('term','Term'),district='Muhanga',
                    deadline='2026-12-23',experience_years='2-5')
        for rows in ([base,richer],[richer,base]):
            normalized=reviewed(pd.DataFrame(rows),{})
            self.assertEqual(set(normalized.industry),{'Agriculture'})
            self.assertEqual(set(normalized.job_function),{'Data Science & Analytics'})
            view=consolidate(normalized,set())
            self.assertEqual(len(view),1)
            self.assertEqual(view.iloc[0].source,'jir')
            self.assertTrue(view.iloc[0].deadline_conflict)
            self.assertEqual(view.iloc[0].deadline,pd.Timestamp('2026-12-23'))
            self.assertEqual(consolidate(normalized,{'ngo'}).iloc[0].deadline,pd.Timestamp('2026-12-24'))
        for changes in [dict(district='Huye'),dict(deadline='2027-01-23'),dict(company='Another')]:
            frame=pd.DataFrame([richer,dict(base,**changes)])
            self.assertEqual(len(consolidate(reviewed(frame,{}),set())),2)

    def test_types(self):
        for title,expected in [
            ('Procurement Officer','Employment'), ('Invitation for bids','Tender'),
            ('Vacancy for Senior Consultant','Consultancy'),('Training Officer','Employment'),
            ('Short course in data analysis','Training'), ('Accounting internship','Internship'),
            ('PhD Scholarship','Scholarship'), ('Interview Results for Accountant','Other / review'),
            ('RFQ for training services','Tender'), ('Public notice','Other / review')]:
            with self.subTest(title=title):
                self.assertEqual(category(title),expected)

    def test_geography(self):
        self.assertEqual(len(set(DISTRICTS)),30)
        self.assertEqual(area(' Gisenyi '),'Rubavu')
        self.assertEqual(area('MUSANZE DISTRICT'),'Musanze')
        self.assertEqual(area(None),'')

    def test_reversible_matching(self):
        base=dict(company='Bank of Kigali plc',title=' Analyst job at BK ',sector='ICT',
                  district='Kigali city',education_level='BSc',employment_type='',deadline='2027-01-10',
                  source='portal',source_url='https://portal.org/jobs/1',is_active=True)
        frame=pd.DataFrame([base,dict(base,company='BK',source='bk',source_url='https://bk.rw/1'),
            dict(base,source='third',source_url='https://third.org/3',deadline='2027-02-01'),dict(base,source='another',source_url='https://another.org/4',district='Huye')])
        view=consolidate(standardize(frame),{'bk'})
        self.assertEqual(len(view),3)
        row=view.iloc[0]
        self.assertEqual((row.title,row.company,row.sector,row.education_level),
                         ('Analyst','Bank of Kigali','IT','Bachelor’s'))
        self.assertEqual(row.source,'bk')
        self.assertEqual(row.also_listed,[('portal',base['source_url'])])
        self.assertEqual(frame.iloc[0].company,base['company'])
        self.assertEqual(len(consolidate(standardize(frame.assign(deadline=None)),{'bk'})),4)

    def test_cross_board_variants(self):
        from quality import reviewed
        base=dict(company='Med X Imaging Medical Center Ltd',title='Nurse',
                  district='Kigali',employment_type='Full-time',education_level='',sector='',
                  posted_date='2026-12-09',scraped_at='2026-12-09',deadline='2027-01-08',
                  source='jobinrwanda',source_url='https://www.jobinrwanda.com/job/nurse-6',
                  is_active=True,experience_years='3 years')
        copy=dict(base,company='MED-X Imaging Medical Center Ltd',source='jobnziza',
                  source_url='https://jobnziza.com/read_job_post/nurse-1',experience_years='',
                  education_level='Bachelor’s',job_level='Senior')
        def merge(*rows):
            return consolidate(reviewed(pd.DataFrame(rows),{}),set())
        for rows in [(base,copy),(copy,base)]:
            result=merge(*rows)
            self.assertEqual(len(result),1)
            self.assertEqual(result.iloc[0].source,'jobnziza')
            self.assertEqual(result.iloc[0].experience_years,'3 years')
        self.assertEqual(len(merge(base,dict(base,source_url=base['source_url'].replace('/job/','/index.php/job/')))),1)
        for a,b in [('Rwanda Social Security Board(RSSB)','Rwanda Social Security Boardrssb'),
                    ('King Faisal Hospital Rwanda (KFHR)','King Faisal Hospital Rwanda Kfhr'),
                    ('Rwanda Society of Obstetricians and Gynecologists (RSOG)',
                     'Rwanda Society Obstetricians And Gynecologists Rsog')]:
            self.assertEqual(len(merge(dict(base,company=a),dict(copy,company=b))),1)
        first=dict(base,company='Expertise France',title='Deputy Team Leader')
        second=dict(copy,company='Expertise France',title=first['title'],employment_type='Consultancy')
        self.assertEqual(len(merge(first,second)),1)
        for change in [dict(district='Huye'),dict(posted_date='2026-11-11'),
                       dict(employment_type='Internship'),dict(deadline='2027-02-01')]:
            self.assertEqual(len(merge(first,dict(second,**change))),2)
        direct=dict(base,company='Spark MicroGrants',title='Deputy Country Director, Partnerships',
                    deadline=None,source='sparkmicrogrants',source_url='https://sparkmicrogrants.bamboohr.com/careers/186')
        portal=dict(copy,company='SPARK',title=direct['title'],district='',source='ngo',
                    source_url='https://ngojobsinafrica.com/job/deputy-country-director-partnerships/')
        merged=merge(direct,portal)
        self.assertEqual(len(merged),1)
        self.assertEqual(merged.iloc[0].company,'Spark MicroGrants')
        self.assertEqual(merged.iloc[0].district,'Kigali')
        self.assertEqual(merged.iloc[0].deadline,pd.Timestamp(base['deadline']))
        self.assertEqual(len(merge(direct,dict(portal,source_url='https://example.com/job'))),2)

    def test_portal_contract_noise(self):
        from quality import reviewed
        base=dict(title='WASAC - Senior Engineer, Production',company='WASAC',
                  source='grj',source_url='https://www.greatrwandajobs.com/jobs/job-detail/job-WASAC-Engineer-job-at-WASAC-49963',
                  district='Kigali',sector='Tender',employment_type='',education_level='',
                  deadline='2026-12-31',posted_date='2026-12-11',is_active=True)
        other=dict(base,source='portal',source_url='https://example.org/1',sector='')
        view=consolidate(reviewed(pd.DataFrame([base,other]),{}),set())
        self.assertEqual(len(view),1)
        self.assertEqual(view.iloc[0].category,'Employment')
        tender=dict(base,title='Tender for supply of equipment',source_url='https://example.org/tender')
        self.assertEqual(standardize(pd.DataFrame([tender])).iloc[0].category,'Tender')
        for a,b in [('WFP - World Food Programme','World Food Programme'),
                    ('ILO - International Labour Organization','International Labour Organization'),
                    ('Partners In Health/Inshuti Mu Buzima (PIH)','Partners in Health')]:
            frame=pd.DataFrame([dict(base,company=a),dict(other,company=b)])
            self.assertEqual(len(consolidate(reviewed(frame,{}),set())),1)

    def test_notice_and_review_label(self):
        base=dict(title='Rehabilitation works of Bugarama marshland',company='Example',
                  district='Kigali',source='portal',source_url='https://example.org/1',
                  category='Other / review',posted_date='2026-11-14',deadline='2027-01-05',
                  is_active=True,detail_size=900)
        other=dict(base,source='second',source_url='https://example.com/2',
                   category='Tender',posted_date='2026-11-15',detail_size=20)
        merged=consolidate(pd.DataFrame([base,other]),set())
        self.assertEqual(len(merged),1)
        self.assertEqual(merged.iloc[0].source,'portal')
        self.assertEqual(merged.iloc[0].category,'Tender')
        separate=dict(other,district='Huye')
        self.assertEqual(len(consolidate(pd.DataFrame([base,separate]),set())),2)

    def test_redirect_safety(self):
        self.assertEqual(redirect('https://example.org/',{'location':'https://www.example.org/a'}),'https://www.example.org/a')
        for target in ('http://example.org/','https://other.org','https://127.0.0.1'):
            with self.assertRaises(PermissionError):
                redirect('https://example.org/',{'location':target})

    def test_survey(self):
        self.assertTrue(all(p['host'] in targets() for p in records('portals')))
        data=assess('https://example.org/','<a href="/jobs/1">Associate - Kigali</a>')
        self.assertEqual(data['local'],['https://example.org/jobs/1'])

    def test_wasac(self):
        f=next(f for f in records('feeds') if f['key']=='wasac')
        def notice(title):
            return f'<tr class="job"><td><a href="/jobs/1">{title}</a></td><td>Group</td><td>01/01/2099</td><td>Apply</td></tr>'
        self.assertEqual(parse(f,'Deadline'+notice('Interview results for job vacancy')),[])
        self.assertEqual(parse(f,'Deadline'+notice('Job vacancy - Manager'))[0]['deadline'],'2099-01-01')

    def test_remote(self):
        f=next(f for f in records('feeds') if f['key']=='himalayas')
        self.assertEqual(parse(f,'{"jobs":[{"locationRestrictions":["USA"]}]}'),[])

    def test_cmu(self):
        f=next(f for f in records('feeds') if f['key']=='cmuafrica')
        template='<h3>Lecturer</h3><a href="https://{}/CMU/job/Kigali-Rwanda/123">Apply</a>'
        data=template.format('cmu.wd115.myworkdayjobs.com')+template.format('example.org')
        self.assertEqual([r['title'] for r in parse(f,data)],['Lecturer'])

    def test_workable_location(self):
        f=next(f for f in records('feeds') if f['key']=='inkomoko')
        data='{"jobs":[{"title":"Officer","country":"Rwanda","url":"/jobs/1"},{"title":"Director","country":"Kenya","url":"/jobs/2"}]}'
        self.assertEqual([r['title'] for r in parse(f,data)],['Officer'])

    def test_ngo_fallback(self):
        from unittest.mock import patch
        from collect import collect
        f=next(f for f in records('feeds') if f['key']=='ngojobsafrica')
        card='<article class="noo_job job_location-rwanda"><h3 class="loop-item-title"><a href="/jobs/1">Teacher</a></h3><span class="job-company">A</span><time>May 1, 2026</time></article>'
        with patch('collect.read_page',side_effect=[(f['url'],200,'',{}),(f['url'],200,card,{})]):
            self.assertEqual(collect(f)[0]['title'],'Teacher')

    def test_vanguard_wrong_tab(self):
        feed = next(f for f in records('feeds') if f['key']=='vanguard')
        html = """<div id="tab-rwanda"><div class="nectar-hor-list-item">
        <div class="nectar-list-item">Analyst</div><div class="nectar-list-item">Kampala Office</div>
        <a href="/jobs/1">Apply</a></div></div>"""
        self.assertEqual(parse(feed,html),[])
        self.assertEqual(parse(feed,html.replace('Kampala','Kigali'))[0]['title'],'Analyst')

    def test_stellar_location(self):
        feed = next(f for f in records('feeds') if f['key']=='stellar')
        card = """<div class="awsm-job-listing-item"><h2 class="awsm-job-post-title">
        <a href="/jobs/qa/">QA Engineer</a></h2>
        <div class="awsm-job-specification-job-location">Kigali, Rwanda</div></div>"""
        self.assertEqual(parse(feed,card)[0]['district'],'Kigali')
        self.assertEqual(parse(feed,card.replace('Kigali, Rwanda','India / Remote')),[])

    def test_canonical_regions(self):
        import json
        feed = next(f for f in records('feeds') if f['key']=='canonical')
        jobs = [dict(title='Developer',absolute_url=f'https://job-boards.greenhouse.io/canonical/jobs/{i}',
                     location={'name':loc}) for i,loc in enumerate(['Home based - Worldwide',
                    'Home Based - Americas; Home based - EMEA','Home based - APAC','Office Based - London, UK'])]
        rows = parse(feed,json.dumps({'jobs':jobs}))
        self.assertEqual([r['location_raw'] for r in rows],['Remote · Worldwide','Remote · EMEA'])
        self.assertTrue(all(r['is_remote'] and not r['district'] for r in rows))

    def test_sap_country_codes(self):
        feed = next(f for f in records('feeds') if f['key']=='contourglobal')
        card = '<table><tr class="data-row"><td><a class="jobTitle-link" href="/job/1">Operator</a><span class="jobLocation">Kibuye, RW</span></td></tr></table>'
        self.assertEqual(parse(feed,card)[0]['location_raw'],'Kibuye, Rwanda')
        self.assertEqual(parse(feed,'Currently no open positions matching '+card),[])

    def test_talent_pool(self):
        feed = next(f for f in records('feeds') if f['key']=='ampersand')
        card = '<a href="/p/x"><h2>Join our Talent Community</h2><div class="location"><span>Kigali, RW</span></div></a>'
        self.assertEqual(parse(feed,card),[])
        self.assertEqual(len(parse(feed,card.replace('Join our Talent Community','Engineer'))),1)

    def test_directory(self):
        from urllib.parse import urlsplit
        from survey import WATCH
        feeds = {r['key'] for r in records('feeds')}
        for row in records('employer_links'):
            if row['feed']:
                self.assertIn(row['feed'],feeds)
            url = row['careers'] or row['website']
            if url:
                self.assertTrue(url.startswith('https://'),url)
                self.assertIn(urlsplit(url).hostname,WATCH)

    def test_andela_board(self):
        feed = next(f for f in records('feeds') if f['key']=='andela')
        board = '<script>window.data={"jobPostings":[{"title":"Designer","id":"abc-123","locationName":"United Kingdom"}]}</script>'
        self.assertEqual(parse(feed,board),[])
        self.assertEqual(parse(feed,board.replace('United Kingdom','Rwanda'))[0]['source_url'],
                         'https://jobs.ashbyhq.com/andela/abc-123')
        with self.assertRaises(ValueError):
            parse(feed,'Access denied')

    def test_agl_country_pagination(self):
        from collect import collect
        from unittest.mock import patch
        f = next(r for r in records('feeds') if r['key']=='agl')
        card = """<div class="ts-offer-card"><h3 class="ts-offer-card__title">
        <a href="/offre-de-emploi/emploi-agent_101.aspx">Agent</a></h3>
        <ul class="ts-offer-card-content__list"><li>14/12/2026</li><li>CDI</li>
        <li> - Rwanda</li></ul></div>"""
        page = """<input aria-label="Rwanda (1)">
        <a class="ts-ol-pagination-list-item__link" href="?page=2">2</a>"""
        first = (f['url'],200,page+card.replace('Rwanda','Kenya'),{})
        with patch('collect.read_page',side_effect=[first,(f['url'],200,card+card,{})]):
            result = collect(f)
            self.assertEqual(len(result),1)
            self.assertEqual(result[0]['posted_date'],'2026-12-14')
        with patch('collect.read_page',side_effect=[first,first]):
            with self.assertRaises(ValueError):
                collect(f)

    def test_ipa_country_groups(self):
        f=next(x for x in records('feeds') if x['key']=='ipa')
        page='<div class="view-grouping-content"><h3>Rwanda</h3><a class="link-stnd" href="/director">Director</a><h3>Uganda</h3><a class="link-stnd" href="/manager">Manager</a></div>'
        self.assertEqual([r['title'] for r in parse(f,page)],['Director'])

    def test_lever_location(self):
        import json
        f=next(x for x in records('feeds') if x['key']=='airalo')
        job={'text':'Analyst','hostedUrl':'https://jobs.lever.co/airalo/1','categories':{'location':'Canada'}}
        self.assertEqual(parse(f,json.dumps([job])),[])
        job['categories']['allLocations']=['Canada','Kigali']
        self.assertEqual(parse(f,json.dumps([job]))[0]['district'],'Kigali')

    def test_remote_evidence(self):
        import json
        f=next(x for x in records('feeds') if x['key']=='jobicy')
        jobs=[dict(jobTitle='Analyst',companyName='Acme',jobGeo=loc,url=f'https://jobicy.com/jobs/{i}')
              for i,loc in enumerate(['USA','Europe','Remote','Anywhere','Rwanda',''])]
        rows=parse(f,json.dumps({'jobs':jobs}))
        self.assertEqual([r['location_raw'] for r in rows],['Remote · Worldwide','Remote · Rwanda eligible'])
        self.assertTrue(all(r['is_remote'] for r in rows))

    def test_remote_rss(self):
        f=next(x for x in records('feeds') if x['key']=='wwr')
        item="""<item><title>A &amp; B: Data Engineer</title><region>Anywhere in the World</region>
        <pubDate>Mon, 14 Dec 2026 05:23:30 +0000</pubDate><link>https://weworkremotely.com/jobs/123</link></item>"""
        def rss(x):
            return parse(f,'<rss><channel>'+x+'</channel></rss>')
        self.assertEqual(rss(item)[0]['company'],'A & B')
        self.assertEqual(rss(item.replace('</item>','<country>Germany</country></item>')),[])
        self.assertEqual(rss(item.replace('</item>','<expires_at>Mon, 14 Dec 2020 05:23:30 +0000</expires_at></item>')),[])

    def test_portal_missing_layout(self):
        f=next(x for x in records('feeds') if x['key']=='jobgether')
        with self.assertRaises(ValueError):
            parse(f,'Temporarily unavailable')

    def test_ngo_expired_section(self):
        f=next(x for x in records('feeds') if x['key']=='ngojobboard')
        card='<a class="wpjb-job_title" href="/post/1"><div class="wpjb-title">Officer</div><span class="wpjb-company_name">Org</span><span class="wpjb-job_location">Kigali</span></a>'
        page='<div class="active_jobs_list">'+card.replace('Kigali','Nairobi')+'</div><div class="expired_jobs_list">'+card+'</div>'
        self.assertEqual(parse(f,page),[])
        self.assertEqual(len(parse(f,page.replace('Nairobi','Kigali'))),1)

    def test_water_jobs(self):
        f=next(x for x in records('feeds') if x['key']=='joshswaterjobs')
        card='<a href="/opportunities/1"><p>Researcher</p><p>Org</p><p>Rwanda</p></a>'
        self.assertEqual(parse(f,card)[0]['company'],'Org')
        self.assertEqual(parse(f,card.replace('Rwanda','Kenya')),[])

    def test_review_links(self):
        from survey_summary import candidate
        self.assertEqual(candidate('example.org',{'careers':['https://other.org/jobs']}),'')
        url='https://jobs.lever.co/demo'
        self.assertEqual(candidate('www.example.org',{'candidates':[url]}),url)

    def test_inyange_status(self):
        f=next(x for x in records('feeds') if x['key']=='inyange')
        row='<tr><th>Engineer</th><td data-label="Status">Closed</td><td><a href="/careers/1">Details</a></td></tr>'
        self.assertEqual(parse(f,row),[])
        self.assertEqual(len(parse(f,row.replace('Closed','Open'))),1)

class UndatedSyndicationTests(unittest.TestCase):
    def test_official_anchor(self):
        rows = pd.DataFrame([
            dict(title='Technical Advisor, Monitoring, Evaluation and Learning (MEL)',
                 company=company, source=source, district='Kigali', deadline=pd.NaT,
                 category='Employment', scraped_at='2026-12-'+day, is_active=True,
                 experience_years='5+' if source=='chaiglobal' else '',
                 source_url='https://'+source+'.example/jobs/1')
            for company,source,day in [
                ('Clinton Health Access Initiative (CHAI)','unjobs','01'),
                ('CHAI - Clinton Health Access Initiative','untalent','13'),
                ('Clinton Health Access Initiative','chaiglobal','14')]])
        def check(df):
            return consolidate(df, {'chaiglobal'}, reconcile=False)
        result = check(rows)
        self.assertEqual(result.source.tolist(), ['chaiglobal'])
        self.assertEqual(result.iloc[0].experience_years, '5+')
        self.assertEqual(len(result.iloc[0].also_listed), 2)
        self.assertEqual(len(check(rows.iloc[:2])), 2)
        for field,value in [('district','Huye'),('scraped_at','2026-10-01'),
                            ('company','Other organisation'),('source','chaiglobal')]:
            other = rows.copy()
            other.loc[0,field] = value
            self.assertGreaterEqual(len(check(other)),2)

class SourcePriorityTests(unittest.TestCase):
    def setUp(self):
        self.base = dict(title='Call for Applications – 2027 Intake_horex MEL Career Development Program',
                         company='Horizon Excellence Horex Ltd', district='Kigali',
                         source='portal', source_url='https://board.example/post/1',
                         posted_date='2026-12-08', deadline='2027-01-07',
                         evidence='Application deadline: 15 January 2027', is_active=True,
                         sector='', employment_type='', education_level='', experience_years='5+')
        self.copy = dict(self.base,company='The Horizon of Excellence (HOREX) Ltd',
                         source='second',source_url='https://second.example/post/1',deadline='2027-01-15')

    def merge(self,*rows):
        from quality import reviewed
        return consolidate(reviewed(pd.DataFrame(rows),{}),{'official'})

    def test_reliefweb_codes(self):
        for short, company in [('OAF','One Acre Fund'),('IVI','International Vaccine Institute')]:
            board=dict(self.base,source='reliefweb',company=short,title='Senior Training Lead')
            direct=dict(board,source='official',source_url='https://employer.example/1',company=company)
            rows=self.merge(board,direct)
            self.assertEqual(len(rows),1)
            self.assertEqual(rows.iloc[0].source,'official')
        self.assertEqual(self.merge(dict(board,company='Spark')).iloc[0].company,'Spark')

    def test_corroborated_notice(self):
        for rows in [(self.base,self.copy),(self.copy,self.base)]:
            view=self.merge(*rows)
            self.assertEqual(len(view),1)
            self.assertEqual(view.iloc[0].deadline,pd.Timestamp('2027-01-15'))
            self.assertTrue(view.iloc[0].deadline_conflict)

    def test_official_beats_richer_board(self):
        official=dict(self.copy,source='official',evidence='',experience_years='',source_url='https://employer.example/1')
        for rows in [(official,self.base),(self.base,official)]:
            view=self.merge(*rows)
            self.assertEqual(len(view),1)
            self.assertEqual(view.iloc[0].source_url,official['source_url'])
            self.assertEqual(view.iloc[0].experience_years,'5+')
        other=dict(official,source_url='https://employer.example/2')
        self.assertEqual(len(self.merge(official,other)),2)

    def test_same_board_requires_matching_evidence(self):
        a=dict(self.base,evidence='identical detailed notice '*30)
        b=dict(a,source_url='https://board.example/post/2')
        self.assertEqual(len(self.merge(a,b)),1)
        self.assertEqual(len(self.merge(a,dict(b,evidence='different '*80))),2)

    def test_delayed_syndication(self):
        direct=dict(self.copy,source='official',posted_date='2026-10-01')
        board=dict(self.base,deadline='2027-01-15',posted_date='2026-12-10')
        frame=pd.DataFrame([dict(x,category='Employment') for x in (board,direct)])
        view=consolidate(frame,{'official'},reconcile=False)
        self.assertEqual(view.source.tolist(),['official'])

class ClosingTimeTests(unittest.TestCase):
    def test_advert_clock(self):
        from quality import closing_time
        day = pd.Timestamp('2026-12-17')
        for clock,hour in [('4:00 PM',16),('12:00 PM',12),('09h00',9)]:
            text='Deadline for submission: 17th December, 2026 at '+clock
            self.assertEqual(closing_time(text,day),day+pd.Timedelta(hours=hour))
        self.assertEqual(closing_time('Deadline: 18 December 2026 at 4:00 PM',day),day)

class BoardAttributionTests(unittest.TestCase):
    def test_missing_board_fields(self):
        from quality import reviewed
        firm = 'African Institute for Mathematical Sciences (AIMS)'
        role = 'Communications Manager, Mastercard Foundation Scholars Program'
        tender = 'Request for Quotation for Supply and Installation of Smart Board at AIMS Rwanda (Kiyovu)'
        for title, other, end in [
            (role+' at AIMS',role,'2027-01-15'),
            (tender.replace('for Supply','for the Supply'),tender+' tender at '+firm,'2027-01-30 17:00')]:
            base=dict(company=firm,title=title,source='jobnziza',source_url='https://jobnziza.com/a',
                      district='Kigali',deadline=end[:10],posted_date='2026-12-17',is_active=True,
                      sector='',employment_type='',education_level='',
                      evidence='Sent no later than 17:00 CAT on 30th January 2027')
            copy=dict(base,title=other,district='',source='grj',source_url='https://example.org/b',
                      posted_date='2026-12-19',deadline=None)
            for pair in ([base,copy],[copy,base]):
                merged=consolidate(reviewed(pd.DataFrame(pair),{}),set())
                self.assertEqual(len(merged),1)
                self.assertEqual(merged.iloc[0].deadline,pd.Timestamp(end))
                self.assertEqual(merged.iloc[0].district,'Kigali')
            for change in (dict(title=other+' at Huye'),dict(district='Huye'),dict(company='Different Institute')):
                self.assertEqual(len(consolidate(reviewed(pd.DataFrame([base,dict(copy,**change)]),{}),set())),2)

    def test_short_role_with_official_anchor(self):
        base=dict(title='Practicum Lead',company='Partners in Health',source='official',
                  district='',category='Employment',scraped_at='2026-12-18',
                  deadline=None,is_active=True,source_url='https://example.org/1')
        board=dict(base,source='board',district='Kigali',source_url='https://board.example/a',
                   deadline='2027-01-01')
        for rows in ([board,base],[base,board]):
            result=consolidate(pd.DataFrame(rows),{'official'})
            self.assertEqual(result.source.tolist(),['official'])
            self.assertEqual(result.iloc[0].district,'Kigali')
        other=dict(board,scraped_at='2026-11-18')
        self.assertEqual(len(consolidate(pd.DataFrame([base,other]),{'official'})),2)

class RepostedTitles(unittest.TestCase):
    def merge(self, *changes):
        from quality import reviewed
        base = dict(title='Senior Data Engineer',company='Water and Sanitation Corporation ( WASAC )',
                    district='Kigali',source='grj',posted_date='2026-12-21',deadline='2026-12-31',
                    sector='',education_level='',employment_type='',is_active=True)
        rows = [dict(base,source_url=f'https://www.greatrwandajobs.com/jobs/{i}') | change
                for i,change in enumerate(changes)]
        return consolidate(reviewed(pd.DataFrame(rows),{}),set())

    def test_same_board_prefix(self):
        view=self.merge({},dict(title='WASAC - Senior Data Engineer',posted_date='2026-12-11'),
                        dict(title='Senior Data Centre Engineer'),dict(title='RAIA - Senior Data Engineer'))
        self.assertEqual(len(view),3)
        self.assertEqual(len(view.iloc[0].also_listed),1)
        self.assertEqual(len(self.merge({},dict(title='WASAC - Senior Data Engineer',district='Huye'))),2)

    def test_sales_copy(self):
        from quality import named_employer
        self.assertEqual(named_employer('About Kivu Choice: Kivu Choice is a company'),'Kivu Choice')
        a=dict(company='Kivu Choice Ltd',title='Sales Manager')
        self.assertEqual(len(self.merge(dict(a,source='jir'),dict(a,title='Sales Manager BuySales Leads'))),1)

    def test_secondary_board_sales_copies(self):
        from quality import _KIVU_SALES
        a,b=sorted(_KIVU_SALES)
        view=self.merge(dict(company="",source="jobrwanda",title="Sales Manager",source_url=a+"/",posted_date="2026-12-15",deadline=None),
                        dict(company="Kivu Choice Ltd",source="jobrwanda",title="Sales Manager BuySales Leads",source_url=b+"/",deadline=None),
                        dict(company="Kivu Choice Ltd",source="jir",title="Sales Manager",deadline="2026-12-30"))
        self.assertEqual(view.title.tolist(),["Sales Manager"])

    def test_public_employer(self):
        a=dict(title='Plant Pathology Technician',company='Rwanda Agriculture And Animal Resources Development Board')
        b=dict(a,company='RWANDA AGRICULTURE AND ANIMAL RESOURCES DEVELOPEMENT BOARD (RAB)',
               source='mifotra',source_url='https://recruitment.mifotra.gov.rw',district='')
        view=self.merge(a,b)
        self.assertEqual(view.source.tolist(),['mifotra'])
        self.assertEqual(view.iloc[0].district,'Kigali')

class VacancyClusters(unittest.TestCase):
    def test_hosted_internships(self):
        base = dict(company='University of Global Health Equity (UGHE)',category='Internship',
                    district='Kigali',source='board',posted_date='2026-12-20',
                    deadline='2027-01-18',is_active=True)
        rows = []
        for i,(title,copy) in enumerate([
                ('Intern, Research & MedEdAfrica','Research and MedEdAfrica Intern'),
                ('Communications and MedEdAfrica Intern','Communications and MedEdAfrica Intern'),
                ('Admissions Intern','Admissions Interns x 3')]):
            rows.extend([dict(base,title=title,source='pih',company='Partners in Health',
                              source_url=f'https://employer.org/{i}',deadline=None,posted_date='2026-12-18'),
                         dict(base,title=copy,source_url=f'https://board.org/{i}')])
        rows.extend([dict(base,title='Admissions Intern',source_url='https://board.org/4'),
                     dict(base,title='Admissions Interns',source='other',source_url='https://other.org/5')])
        for i in (0,2,4):
            for source,city in [('news','Kigali'),('network','')]:
                rows.append(dict(rows[i],source=source,district=city,
                                 source_url=f'https://{source}.org/{i}'))
        rows.append(dict(rows[3],source='another',district='',source_url='https://another.org/1'))
        for data in (rows,rows[::-1]):
            out=consolidate(pd.DataFrame(data),{'pih'})
            self.assertEqual(sorted(map(len,out.also_listed)),[3,4,5])
            self.assertEqual(set(out.source),{'pih'})
            self.assertTrue(out.deadline.notna().all())
        for change in [dict(company='Another university'),dict(district='Huye'),
                       dict(posted_date='2026-11-20'),dict(category='Employment')]:
            self.assertEqual(len(consolidate(pd.DataFrame([rows[0],dict(rows[1],**change)]),{'pih'})),2)
        other=dict(rows[0],source_url='https://employer.org/another')
        self.assertEqual(len(consolidate(pd.DataFrame([rows[0],rows[1],other]),{'pih'})),3)

class RepostEvidence(unittest.TestCase):
    def merge(self,*changes):
        from quality import reviewed
        base=dict(title='Agronomist',company='Example Tea Company',source='board',
                  district='Kigali',posted_date='2026-12-16',deadline='2026-12-31',
                  sector='',education_level='',employment_type='',is_active=True,
                  experience_years='',evidence='')
        rows=[base|dict(source_url=f'https://board.org/{i}')|change for i,change in enumerate(changes)]
        return consolidate(reviewed(pd.DataFrame(rows),{}),{'official'})

    def test_district_and_sparse_repost(self):
        other=dict(source='second',district='Rusizi')
        sparse=dict(company='',source='jobrwanda',deadline=None,evidence='Example Tea Company Ltd is recruiting')
        view=self.merge(dict(evidence='Based in Rusizi District'),other,sparse)
        self.assertEqual(view.district.tolist(),['Rusizi'])
        self.assertEqual(len(self.merge({},other)),2)
        self.assertEqual(len(self.merge({},dict(sparse,evidence=''))),2)

    def test_ministry_prefix_keeps_department(self):
        a=dict(company='East African Community',title='Principal Agricultural Officer (EACS)')
        b=dict(company='Ministry',source='mifotra',title='EAC - '+a['title'])
        self.assertEqual(len(self.merge(a,b)),1)
        self.assertEqual(len(self.merge(a,b|dict(title='EAC - Principal Agricultural Officer (LVBC)'))),2)

    def test_remote_slug(self):
        a=dict(title='Customer Success Manager',deadline=None,district='',
               source_url='https://himalayas.app/companies/test/jobs/customer-success-manager')
        b=a|dict(source_url=a['source_url']+'-9949800098')
        self.assertEqual(self.merge(a,b).source_url.tolist(),[b['source_url']])
        self.assertEqual(len(self.merge(a,b|dict(company='Another firm'))),2)

    def test_extension_and_different_roles(self):
        text=' '.join('term'+str(i) for i in range(80))
        a=dict(title='Director - People and Culture',deadline='2026-12-25',evidence=text)
        b=dict(title=a['title'],evidence=text+' Application deadline: 31 December 2026')
        c=dict(title='Director of People and Culture',source='another',evidence=text)
        view=self.merge(a,b,c)
        self.assertEqual(view.deadline.tolist(),[pd.Timestamp('2026-12-31')])
        self.assertEqual(len(self.merge(a,b|dict(evidence='unrelated'))),2)
        self.assertEqual(len(self.merge(dict(title='People and Culture Manager'),
            dict(title='People and Culture Admin & HRIS Officer'))),2)

    def test_shortened_and_dual_grade_board_titles(self):
        official=dict(source='official',title='Rwanda Investigations Specialist [Fixed-Term]')
        copies=[dict(source='jobrwanda',title='Investigations Specialist',deadline=None),
                dict(source='jobrwanda',title=official['title'],deadline=None),
                dict(source='news',title='Rwanda Investigations Specialist',deadline=None),
                dict(source='network',title='Rwanda Investigations Specialist/Senior Specialist [Fixed-Term]',district='')]
        for items in ([official,*copies],[*copies[::-1],official]):
            result=self.merge(*items)
            self.assertEqual(result.source.tolist(),['official'])
            self.assertEqual(len(result.iloc[0].also_listed),4)
        for change in (dict(title='Senior Investigations Specialist'),dict(district='Huye'),
                       dict(company='Another Company'),dict(deadline='2027-01-30')):
            self.assertEqual(len(self.merge(official,copies[0]|change)),2)
        self.assertEqual(len(self.merge(official,official,copies[0])),3)

class UntalentArchiveTests(unittest.TestCase):
    def test_archive_marker_overrides_apply_button(self):
        from untalent_board import board_status
        from unittest.mock import patch
        from collect import collect
        feed=next(f for f in records('feeds') if f['key']=='untalent')
        card="""<div class="job-card card"><div class="job-card-meta">
        <div class="job-title"><a href="/jobs/open">Officer</a></div>
        <div class="organisation">Org</div><div class="locations">Kigali</div>
        </div><div class="deadline"></div><a>Apply now</a></div>"""
        boundary='<div class="card"><b>After this post, you will find only expired jobs.</b></div>'
        archive=boundary+card.replace('/open','/closed')
        page=card+archive+'<a href="?page=2">Next</a>'
        self.assertEqual(parse(feed,archive),[])
        self.assertEqual(board_status(page),({'https://untalent.org/jobs/open'},{'https://untalent.org/jobs/closed'}))
        with patch('collect.read_page',return_value=(feed['url'],200,page,{})) as read:
            self.assertEqual([r['source_url'] for r in collect(feed)],['https://untalent.org/jobs/open'])
            self.assertEqual(read.call_count,1)
        self.assertEqual(parse(feed,card.replace('deadline">','deadline">Deadline passed')),[])

class ProjectTitles(unittest.TestCase):
    def test_project_and_function_abbreviations(self):
        rows=[]
        for i,(title,company,source) in enumerate([
            ('Every Child Belongs (ECB) MEAL Specialist','World Vision','board'),
            ('ECB – Monitoring, Evaluation, Accountability and Learning Specialist','World Vision','board'),
            ('Every Child Belongs(ECB) MEAL Specialist','World Vision International Rwanda','portal'),
            ('ECB - MEAL Specialist','WVI - World Vision International','untalent'),
            ('Every Child Belongs Meal Specialist','','jobrwanda'),
            ('ECB - MEAL Specialist','World Vision International','worldvision'),
            ('ECB Senior Program Manager','World Vision','board'),
            ('ECB MEAL Specialist','Other firm','third'),
        ]):
            rows.append(dict(title=title,company=company,source=source,source_url=f'https://example.org/{i}',
                             district='Kigali',posted_date='2026-12-17',category='Employment',is_active=True,
                             deadline=None if source in ('jobrwanda','untalent') else '2026-12-31'))
        for data in (rows,rows[::-1]):
            view=consolidate(pd.DataFrame(data),{'worldvision'})
            self.assertEqual(len(view),3)
            self.assertEqual(len(view[view.source=='worldvision'].iloc[0].also_listed),5)
        another=dict(rows[5],source_url='https://example.org/another')
        self.assertEqual(len(consolidate(pd.DataFrame([rows[5],another]),{'worldvision'})),2)

    def test_workday_sitemap(self):
        from workday_sitemap import postings
        import json
        feed=next(f for f in records('feeds') if f['key']=='worldvision')
        slug='Specialist_JR100'
        url=feed['url'].rsplit('/',1)[0]+'/job/Kigali-Rwanda/'+slug
        xml=f'<urlset><url><loc>{url}</loc></url></urlset>'
        item=dict(title='Specialist',posted=True,canApply=True,jobPostingId=slug,
                  jobPostingSiteId='WorldVisionInternational',location='Kigali, Rwanda',
                  jobDescription='Job',startDate='2026-12-16',endDate='2027-01-01')
        def read(path,cache):
            return path,200,json.dumps(dict(jobPostingInfo=item)),{}
        data=parse(feed,postings(feed,xml,read,{}))
        self.assertEqual(data[0]['source_url'],url)
        self.assertEqual(data[0]['deadline'],'2026-12-31')
        item['canApply']=False
        self.assertEqual(postings(feed,xml,read,{}),[])

    def test_workday_cache_expires(self):
        from workday_sitemap import cached_postings
        from datetime import datetime, timedelta
        import json
        from pathlib import Path
        feed=next(f for f in records('feeds') if f['key']=='worldvision')
        data=json.loads(Path('registry/workday_snapshot.json').read_text())
        checked=datetime.fromisoformat(data['checked'])
        self.assertTrue(cached_postings(feed,checked))
        self.assertFalse(cached_postings(feed,checked+timedelta(days=1)))

class SiteSuffixTests(unittest.TestCase):
    def test_site_and_distinct_institutions(self):
        from quality import closing_time
        base=dict(title='Administrative Assistant Officer',company='Kigali Multiservice Cooperative Kmc',
                  category='Employment',district='Kigali',posted_date='2026-12-16',deadline='2026-12-28',
                  source='board',source_url='https://board.org/1',is_active=True)
        site=dict(base,company='Kigali Multiservice Cooperative (KMC)',source='second',
                  source_url='https://second.org/2',posted_date='2026-12-21',
                  title=base['title']+' – KMC KICUKIRO-ZINIA')
        def count(*rows):
            return len(consolidate(pd.DataFrame(rows),set()))
        self.assertEqual(count(base,site),1)
        self.assertEqual(count(site,base),1)
        self.assertEqual(count(base,site,dict(site,title=base['title']+' – KMC GASABO')),3)
        for role in ('Senior Procurement Officer','Principal Environment and Natural Resources Officer'):
            self.assertEqual(count(dict(base,title=role+' (EACS)'),dict(site,title=role+' (LVBC)')),2)
        for text in ('Deadline: 28/12/2026 at 5:00 PM','Deadline: Monday, 28/12/2026 17:00'):
            self.assertEqual(closing_time(text,pd.Timestamp(base['deadline'])),pd.Timestamp('2026-12-28 17:00'))
