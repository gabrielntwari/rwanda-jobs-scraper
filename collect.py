"""Collect reviewed public feeds only. Run without --save for a read-only check."""
import argparse
import hashlib
import json
import re
import time
from datetime import date, datetime, timezone
from urllib.parse import parse_qs, quote, urljoin, urlsplit

from urllib3.exceptions import HTTPError, ConnectTimeoutError, ReadTimeoutError
import pandas as pd
from bs4 import BeautifulSoup
from discover import read_page, records
import public_portals
from untalent_board import sections
from quality import stated_deadline, experience

LOCAL = re.compile(r'\b(Rwanda|Kigali)\b', re.I)


def day(value):
    if not value:
        return ''
    try:
        return date.fromisoformat(value[:10]).isoformat()
    except ValueError:
        return ''


def closes(text):
    m = re.search(r'(?:Closes|Closing at:)\s+(\d{1,2} [A-Za-z]{3} \d{4})', text)
    if m:
        return datetime.strptime(m[1], '%d %b %Y').date().isoformat()
    return ''


def postings(value):
    if isinstance(value, list):
        for v in value:
            yield from postings(v)
    elif isinstance(value, dict):
        if value.get('@type') == 'JobPosting':
            yield value
        for k in ('@graph','itemListElement','item'):
            yield from postings(value.get(k))


def mtn_experience(text):
    # The opening requirement is the total. Later clauses can specify leadership.
    match = re.match(r"^\s*(\d{1,2})\s*\+\s*years?['’]?\s+(?:[\w/-]+\s+){0,12}experience\b",text,re.I)
    if match and 0 < int(match[1]) <= 50:
        return match[1]+'+'
    return experience(text)


def parse(feed, data):
    url, kind = feed['url'], feed['parser']
    host = urlsplit(url).hostname
    rows = {}
    empty = False

    def add(title, href, company=None, location='Rwanda', posted='', deadline='', description=''):
        remote = feed['key']=='canonical' and location in ('Remote · Worldwide','Remote · EMEA')
        if kind in public_portals.KINDS:
            remote = location in (public_portals.WORLD,public_portals.LOCAL)
        if not href or not title or not (remote or LOCAL.search(location)):
            return
        link = urljoin(url, href)
        u = urlsplit(link)
        domains = {host,host.removeprefix('www.')}
        if kind == 'lever':
            domains.add('jobs.lever.co')
        if feed['key']=='teachforall':
            domains.add('teachforall.org')
        if kind == 'vanguard':
            domains.add('vanguardeconomics0-my.sharepoint.com')
        if kind == 'sonarwa':
            domains.add('api.sonarwalife.co.rw')
        if kind == 'cmu':
            domains.add('cmu.wd115.myworkdayjobs.com')
        if kind == 'greenhouse':
            domains.update(['job-boards.greenhouse.io','boards.greenhouse.io',
                            'oneacrefund.org','www.zipline.com','job-boards.eu.greenhouse.io'])
        if u.scheme != 'https' or u.netloc.lower() not in domains or link == url or len(link)>950:
            return
        key = hashlib.sha256(link.encode()).hexdigest()[:32]
        rows[key] = dict(id=key, duplicate_hash=key, source_job_id=key,
            title=' '.join(title.split())[:450], company=(company or feed['name'])[:240],
            source=feed['key'], source_url=link, location_raw=location[:240],
            district='Kigali' if 'kigali' in location.lower() else '',
            posted_date=day(posted), deadline=day(deadline),description=description[:12000])

        if remote:
            rows[key].update(is_remote=True,country='',eligibility_reason=location)

    if kind=='bnr':
        payload=json.loads(data)
        jobs=payload.get('data')
        if payload.get('status')!=200 or not isinstance(jobs,list):
            raise ValueError('Unexpected BNR response')
        empty=not jobs
        for job in jobs:
            ident=str(job.get('id') or '')
            deadline=day(job.get('application_deadline'))
            if not re.fullmatch(r'[a-zA-Z0-9_-]+',ident) or not job.get('title') or not deadline:
                raise ValueError('Unexpected BNR listing')
            if deadline < datetime.now(timezone.utc).date().isoformat():
                empty=True
                continue
            add(job['title'],'/job-description/'+ident,deadline=deadline)
    elif kind=='mtn':
        from zoneinfo import ZoneInfo
        kigali = ZoneInfo('Africa/Kigali')
        now = datetime.now(kigali)
        payload = json.loads(data)
        jobs = payload.get('data') if isinstance(payload,dict) else None
        if not isinstance(jobs,list):
            raise ValueError('Unexpected MTN board')
        empty = True
        for job in jobs:
            if job.get('audience') != 'public' or job.get('isActive') is not True or job.get('acceptingApplications') is False:
                continue
            ident = job.get('jobId') or ''
            title = (job.get('positionTitle') or '').strip()
            if not re.fullmatch(r'JOB[0-9]+',ident) or not title:
                raise ValueError('Invalid MTN vacancy')
            start, end = (pd.to_datetime(job.get(k),utc=True,errors='coerce')
                          for k in ('applicationStartDate','applicationDeadline'))
            if pd.isna(start) or pd.isna(end):
                raise ValueError('Missing MTN application dates')
            if not start <= now <= end:
                continue
            empty = False
            parts = [BeautifulSoup(str(job.get(k) or ''),'html.parser').get_text(' ',strip=True)
                     for k in ('department','experience','educationBackground','mission',
                               'keyPerformanceAreas','applyInstructions')]
            link = urljoin(url,'/jobs/'+ident)
            add(title,link,job.get('organisationName') or feed['name'],
                posted=start.astimezone(kigali).date().isoformat(),
                deadline=end.astimezone(kigali).date().isoformat(),description='\n'.join(parts))
            row = rows[hashlib.sha256(link.encode()).hexdigest()[:32]]
            row.update(source_job_id=ident,experience_years=mtn_experience(parts[1]),
                       job_level=job.get('jobLevel') or '',employment_type=job.get('jobType') or '',
                       sector='IT' if parts[0]=='IT Department' else '')
    elif kind=='bk_roles':
        from zoneinfo import ZoneInfo
        today = datetime.now(ZoneInfo('Africa/Kigali')).date()
        payload = json.loads(data)
        roles = payload.get('data')
        if not isinstance(roles,list) or payload.get('meta',{}).get('pagination',{}).get('total',len(roles)) != len(roles):
            raise ValueError('Incomplete BK vacancies')
        empty = True
        for role in roles:
            info = role.get('attributes') or {}
            details = info.get('jobDetails') or {}
            title = (info.get('position') or '').strip()
            deadline = pd.to_datetime(details.get('applicationDeadline'),errors='coerce')
            if not title or pd.isna(deadline):
                raise ValueError('Check BK position and deadline')
            if deadline.date() < today:
                continue
            empty = False
            purpose = (info.get('jobPurpose') or {}).get('purpose') or ''
            instructions = details.get('howToApply') or ''
            # BK opens descriptions in-place and provides email instructions.
            add(title,'#:~:text='+quote(title,safe=''),posted=info.get('publishedAt'),
                deadline=deadline.date().isoformat(),description=(instructions+' '+purpose).strip())
    elif kind=='teamtailor':
        from xml.etree import ElementTree as ET
        channel = ET.fromstring(data).find('channel')
        if channel is None or channel.findtext('title','').strip() != 'Keyrus Group':
            raise ValueError('Unexpected careers feed')
        for item in channel.findall('item'):
            for place in item.findall('.//{*}location'):
                location = ', '.join(place.findtext('{*}'+k,'') for k in ('city','country'))
                if LOCAL.search(location):
                    link = item.findtext('link','')
                    if urlsplit(link).hostname != host:
                        raise ValueError('Unreviewed regional board')
                    add(item.findtext('title'),link,location=location)
                if place.findtext('{*}country'):
                    empty=True
    elif kind=='jobfeed':
        from xml.etree import ElementTree as ET
        from email.utils import parsedate_to_datetime
        channel = ET.fromstring(data).find('channel')
        if channel is None or feed['name'].lower() not in channel.findtext('title','').lower():
            raise ValueError('Unexpected employer RSS')
        for item in channel.findall('item'):
            place=item.findtext('{*}location') or ''
            if not place and feed['key']=='cimerwa':
                place='Rwanda'
            add(item.findtext('title'),item.findtext('link'),location=place,
                posted=parsedate_to_datetime(item.findtext('pubDate')).date().isoformat())
        empty=True
    elif kind in public_portals.KINDS:
        public_portals.collect_portal(kind,data,add)
        empty = True
    elif kind == 'lever':
        jobs = json.loads(data)
        if not isinstance(jobs,list):
            raise ValueError('Invalid Lever board')
        for job in jobs:
            info = job['categories']
            loc = ', '.join(info.get('allLocations') or [info.get('location') or ''])
            add(job['text'],job['hostedUrl'],location=loc)
        empty = True
    elif kind == 'ashby':
        # Public Ashby boards embed their posting list in the HTML.
        page = data.decode('utf-8') if isinstance(data,bytes) else data
        marker = re.search(r'"jobPostings"\s*:\s*',page)
        if not marker:
            raise ValueError('Missing job board')
        jobs = json.JSONDecoder().raw_decode(page[marker.end():])[0]
        if not isinstance(jobs,list):
            raise ValueError('Unexpected job list')
        for job in jobs:
            places = [job['locationName']] + [place.get('locationName') or place.get('name','')
                      for place in job.get('secondaryLocations') or []]
            if re.fullmatch(r'[a-zA-Z0-9-]+',job['id']):
                add(job['title'],url.rstrip('/')+'/'+job['id'],location=', '.join(places))
        empty = True
    elif kind == 'workable':
        jobs=json.loads(data)['jobs']
        if not isinstance(jobs,list):
            raise ValueError('Invalid feed')
        for job in jobs:
            loc=', '.join(v for v in (job.get('city'),job.get('country')) if v)
            add(job['title'],job['url'],location=loc,posted=job.get('published_on'))
        empty=True
    elif kind in ('himalayas','remotive'):
        jobs = json.loads(data)['jobs']
        if not isinstance(jobs,list):
            raise ValueError('Invalid job feed')
        for job in jobs:
            if kind == 'himalayas':
                if 'Rwanda' not in job['locationRestrictions']:
                    continue
                posted = datetime.fromtimestamp(job['pubDate'],timezone.utc).date()
                expiry = job.get('expiryDate')
                if expiry and datetime.fromtimestamp(expiry,timezone.utc).date() < datetime.now(timezone.utc).date():
                    continue
                add(job['title'],job['guid'],job['companyName'],'Remote · Rwanda eligible',
                    posted.isoformat(),description=job.get('excerpt') or '')
            elif LOCAL.search(job['candidate_required_location']):
                add(job['title'],job['url'],job['company_name'],'Remote · Rwanda eligible',
                    job['publication_date'])
        for row in rows.values():
            row['is_remote']=True
        empty = True
    elif kind in ('rightseat','workday_sitemap'):
        empty = kind=='workday_sitemap'
        for row in data:
            add(**row)
    elif kind == 'greenhouse':
        jobs = json.loads(data)['jobs']
        if not isinstance(jobs,list):
            raise ValueError('Unexpected feed')
        for job in jobs:
            loc = job['location']['name']
            if feed['key']=='canonical':
                areas = {a.strip().lower() for a in loc.split(';')}
                if 'home based - worldwide' in areas:
                    loc = 'Remote · Worldwide'
                elif 'home based - emea' in areas:
                    loc = 'Remote · EMEA'
            add(job['title'], job['absolute_url'], location=loc,
                posted=job.get('first_published'), deadline=job.get('application_deadline'))
        empty = True
    elif kind == 'bamboo':
        payload = json.loads(data)
        for job in payload['result']:
            loc = ', '.join(str(v) for k in ('location','atsLocation')
                            for v in (job.get(k) or {}).values() if v)
            add(job['jobOpeningName'], '/careers/'+str(job['id']), location=loc)
        empty = len(payload['result']) == payload['meta']['totalCount']
    else:
        soup = BeautifulSoup(data,'html.parser')
        text = soup.get_text(' ',strip=True)
        if kind in ('jobvite','wri'):
            if kind=='jobvite':
                selector,place = '.jv-job-list-name a[href^="/pih/job/"]','.jv-job-list-location'
            else:
                selector,place = '.views-field-title a[href^="/careers/jobs/"]','.views-field-field-job-location'
            for card in soup.select('tr'):
                link = card.select_one(selector)
                area = card.select_one(place)
                if not link or not area:
                    continue
                location = ' '.join(area.stripped_strings)
                if location:
                    empty=True
                    add(link.get_text(' ',strip=True),link['href'],location=location)
        elif kind=='singita':
            for link in soup.select('a[href^="/career/"]'):
                if link.h2 and link.p:
                    empty=True
                    add(link.h2.get_text(' ',strip=True),link['href'],location=link.p.get_text(' ',strip=True))
        elif kind=='prime':
            for card in soup.select('tr'):
                link = card.select_one('td a[href*="/available-positions/"]')
                cells = card.select('td')
                if not link or len(cells)<3:
                    continue
                validity = cells[2].get_text(' ',strip=True)
                if re.search(r'\bClosed\b',validity,re.I):
                    empty=True
                    continue
                dates = re.findall(r'[A-Za-z]+ \d{1,2}, \d{4}',validity)
                if len(dates)!=2:
                    raise ValueError('Review Prime validity')
                start,end = [datetime.strptime(d,'%B %d, %Y').date() for d in dates]
                if start<=date.today()<=end:
                    add(link.get_text(strip=True),link['href'],posted=start.isoformat(),deadline=end.isoformat())
                empty=True
        elif kind=='odoo':
            empty = 'There are currently no open job opportunities' in text
            for link in soup.select('a[href^="/jobs/"]'):
                if not re.fullmatch(r'/jobs/(?:detail/)?[\w-]+-\d+/?',link['href']):
                    continue
                heading = link.select_one('h2,h3,h4,h5')
                if not heading:
                    continue
                card = ' '.join(link.stripped_strings)
                cutoff = re.search(r'Apply Before:\s*(\d+\s+\w+\s+\d{4})',card,re.I)
                deadline = datetime.strptime(cutoff[1],'%d %B %Y').date().isoformat() if cutoff else ''
                if deadline and deadline < date.today().isoformat():
                    empty=True
                    continue
                add(heading.get_text(' ',strip=True),link['href'],deadline=deadline,
                    location='Kigali, Rwanda' if 'Kigali' in card else 'Rwanda')
        elif kind=='deel':
            # Deel embeds the public board in Next flight data.
            for script in soup.select('script'):
                raw=script.get_text()
                if 'jobPostings' not in raw or 'self.__next_f.push(' not in raw:
                    continue
                chunk=json.JSONDecoder().raw_decode(raw.split('self.__next_f.push(',1)[1])[0][1]
                if '"jobPostings":' not in chunk or urlsplit(url).path.strip('/') not in chunk:
                    continue
                jobs=json.JSONDecoder().raw_decode(chunk.split('"jobPostings":',1)[1])[0]
                if not isinstance(jobs,list):
                    raise ValueError('Invalid Deel board')
                empty=not jobs
                for job in jobs:
                    title=job.get('title') or job.get('name')
                    link=job.get('url') or job.get('jobPostingUrl')
                    area=json.dumps(job.get('locations') or job.get('location') or '')
                    if not title or area=='""':
                        raise ValueError('Review Deel fields')
                    if not LOCAL.search(area):
                        empty=True
                        continue
                    if not link or urlsplit(urljoin(url,link)).netloc!=host:
                        raise ValueError('Review Deel links')
                    add(title,link,location='Kigali, Rwanda' if 'Kigali' in area else 'Rwanda')
                break
        elif kind=='inyange':
            for card in soup.select('tr'):
                state=card.select_one('td[data-label="Status"]')
                if not state:
                    continue
                if state.get_text(strip=True).casefold()=='closed':
                    empty=True
                    continue
                if state.get_text(strip=True).casefold() not in ('open','active','hiring'):
                    raise ValueError('Unexpected vacancy status')
                link=card.select_one('a[href]')
                end=day(card.time['datetime']) if card.time else ''
                if not link or not card.th:
                    raise ValueError('Missing job link')
                add(card.th.get_text(' ',strip=True),link['href'],deadline=end)
        elif kind=='ngojobboard':
            cards=soup.select('.active_jobs_list a.wpjb-job_title[href]')
            for card in cards:
                loc=card.select_one('.wpjb-job_location')
                org=card.select_one('.wpjb-company_name')
                title=card.select_one('.wpjb-title')
                if loc and org and title:
                    add(title.get_text(' ',strip=True),card['href'],org.get_text(' ',strip=True),
                        loc.get_text(' ',strip=True))
            empty=bool(cards and soup.select_one('.active_jobs_list .wpjb-job_location'))
        elif kind=='waterjobs':
            cards=soup.select('a[href^="/opportunities/"]')
            for card in cards:
                fields=[x.get_text(' ',strip=True) for x in card.select('p')]
                if len(fields)>=3:
                    add(fields[0],card['href'],fields[1],fields[2])
            empty=any(len(c.select('p'))>=3 for c in cards)
        elif kind=='icims':
            for card in soup.select('li.iCIMS_JobCardItem'):
                link=card.select_one('.title a[href]')
                fields={t.get_text(' ',strip=True):t.find_next_sibling('dd').get_text(' ',strip=True)
                        for t in card.select('dt') if t.find_next_sibling('dd')}
                place = ', '.join(v for k,v in fields.items()
                                  if k=='Job Locations' or k.startswith('Primary Job Location'))
                if not place:
                    label = card.select_one('.header .field-label')
                    if label and label.get_text(strip=True) in ('Location','Job Locations'):
                        place = label.parent.get_text(' ',strip=True)
                if not link or not place:
                    continue
                empty=True
                title=re.sub(r'^(?:Descriptive Job Title|Job Posting Title|Job Title|Title)\s+', '',link.get_text(' ',strip=True))
                if not re.search('talent (network|pool)|call for talent',title,re.I):
                    add(title,link['href'].split('?')[0],location=place)
        elif kind=='hrsmart':
            for card in soup.select('table tr'):
                link=card.select_one('a[href*="/Posting/view/"]')
                cells=[x.get_text(' ',strip=True) for x in card.select('td')]
                if link and len(cells)==6:
                    empty=True
                    if LOCAL.search(cells[4]):
                        dates=[datetime.strptime(v,'%d/%m/%Y').date().isoformat() if v else ''
                               for v in (cells[0],cells[5])]
                        add(cells[1],link['href'],location=cells[4],posted=dates[0],deadline=dates[1])
        elif kind == 'ipa':
            roles = soup.select('.view-grouping-content a.link-stnd[href]')
            for a in roles:
                heading = a.find_previous('h3')
                if heading:
                    add(a.get_text(' ',strip=True),a['href'],location=heading.get_text(' ',strip=True))
            empty = bool(roles)
        elif kind == 'jpal':
            for card in soup.select('.node--type-job'):
                a = card.select_one('.job-teaser-title a[href]')
                loc = card.select_one('.job-teaser-country')
                if a and loc:
                    add(a.get_text(' ',strip=True),a['href'],location=loc.get_text(' ',strip=True))
            empty = 'Your search returned no results' in text
        elif kind == 'talentsoft':
            cards = soup.select('.ts-offer-card')
            for card in cards:
                link = card.select_one('.ts-offer-card__title a[href]')
                fields = card.select('.ts-offer-card-content__list li')
                if not link or len(fields)<2:
                    raise ValueError('Unexpected Talentsoft vacancy')
                loc = fields[-1].get_text(' ',strip=True).lstrip('- ')
                if LOCAL.search(loc):
                    posted = datetime.strptime(fields[0].get_text(strip=True),'%d/%m/%Y')
                    add(link.get_text(' ',strip=True),link['href'],location=loc,
                        posted=posted.date().isoformat())
            empty = bool(cards)
        elif kind == 'breezy':
            for link in soup.select('a[href^="/p/"]'):
                loc = link.select_one('.location span')
                if not link.h2 or not loc:
                    continue
                title = link.h2.get_text(' ',strip=True)
                if re.search('talent (community|pool)|general application',title,re.I):
                    continue
                add(title,link['href'],location=loc.get_text(' ',strip=True))
            empty = bool(soup.select_one('a[href^="/p/"] .location span')) or 'no open positions' in text.lower() or "don't currently have any open positions" in text.lower()
        elif kind == 'kazispace':
            # Match the public cards to their ISO deadlines without inferring a year.
            prefix = 'self.__next_f.push('
            stream = ''.join(json.loads(s.text[len(prefix):].rstrip(');'))[1]
                             for s in soup.select('script') if s.text.startswith(prefix+'[1,'))
            start = stream.index('{"success":"Jobs fetched')
            payload = json.JSONDecoder().raw_decode(stream[start:])[0]
            cards = {a['href'] for a in soup.select('article a[href^="/en/jobs/"]')}
            closed = {a['href'] for a in soup.select('article a[href^="/en/jobs/"]')
                      if a.find_parent('article').get_text(' ',strip=True).endswith('Closed')}
            if payload['data'] and not cards:
                raise ValueError('Missing job cards')
            for job in payload['data']:
                href = '/en/jobs/'+job['slug']
                end = day(job.get('deadline'))
                if href not in cards or href in closed or not end or end < datetime.now(timezone.utc).date().isoformat():
                    continue
                if str(job.get('status','')).lower() in ('closed','expired','cancelled'):
                    continue
                add(job['title'],href,(job.get('company') or {}).get('name') or 'Not specified',
                    job.get('location') or '',job.get('createdAt'),end)
            empty = True
        elif kind == 'stellar':
            cards = soup.select('.awsm-job-listing-item')
            for card in cards:
                a = card.select_one('.awsm-job-post-title a[href]')
                loc = card.select_one('.awsm-job-specification-job-location')
                if not a or not loc:
                    raise ValueError('Unexpected Stellar posting')
                add(a.get_text(' ',strip=True),a['href'],location=loc.get_text(' ',strip=True))
            empty = bool(cards) or 'No jobs found' in text
        elif kind == 'vanguard':
            # An office in Kampala has appeared inside the Rwanda tab.
            for card in soup.select('.nectar-hor-list-item'):
                fields = card.select('.nectar-list-item')
                a = card.select_one('a[href]')
                if len(fields)<2 or not a:
                    raise ValueError('Unexpected Vanguard posting')
                loc = fields[1].get_text(' ',strip=True)
                if LOCAL.search(loc):
                    add(fields[0].get_text(' ',strip=True),a['href'],location=loc)
            empty = bool(soup.select_one('#tab-rwanda')) and not LOCAL.search(
                ' '.join(x.get_text(' ',strip=True) for x in soup.select('.nectar-hor-list-item')))
        elif kind == 'sonarwa':
            for a in soup.select('a[href$=".pdf"]'):
                box=a.parent
                match=re.search(r'Deadline\s*:\s*(\d+ \w+ \d{4})',box.get_text(' ',strip=True),re.I)
                if box.h3 and match:
                    end=datetime.strptime(match[1],'%d %B %Y').date()
                    add(box.h3.get_text(strip=True),a['href'],deadline=end.isoformat(),
                        location='Kigali, Rwanda' if 'Kigali' in box.text else 'Rwanda')
        elif kind == 'cmu':
            for a in soup.select('a[href*="myworkdayjobs.com/CMU/job/Kigali-Rwanda/"]'):
                title=a.find_previous(['h2','h3','h4'])
                if a.get_text(strip=True) and title:
                    add(title.get_text(' ',strip=True),a['href'],location='Kigali, Rwanda')
        elif kind == 'igire':
            for a in soup.select('a[href^="/jobs/"]'):
                parts=list(a.stripped_strings)
                if len(parts)>1 and LOCAL.search(' '.join(parts[1:])):
                    add(parts[0],a['href'],location=parts[1])
        elif kind == 'mrservice':
            for a in soup.select('a[href^="/job/"]'):
                if a.h3 and 'apply' in a.text.lower():
                    add(a.h3.get_text(strip=True),a['href'],description=a.p.get_text(' ',strip=True) if a.p else '')
        elif kind == 'reliefweb':
            for card in soup.select('article'):
                a=card.select_one('a[href*="/job/"]')
                place=card.select_one('a[href$="/country/rwa"]')
                org=card.select_one('a[href*="/organization/"]')
                for anchor in card.select('a[href*="advanced-search="]'):
                    filters=parse_qs(urlsplit(anchor['href']).query).get('advanced-search',[''])[0]
                    if filters=='(C198)':
                        place=anchor
                    if re.fullmatch(r'\(S\d+\)',filters):
                        org=anchor
                if not (a and org and place and place.get_text(strip=True).casefold()=='rwanda'):
                    continue
                match=re.search(r'Closing date\s+(\d+ \w+ \d{4})',' '.join(card.stripped_strings),re.I)
                end=datetime.strptime(match[1],'%d %b %Y').date() if match else None
                if end and end < date.today():
                    empty=True
                    continue
                add(a.get_text(' ',strip=True),a['href'],org.get_text(' ',strip=True),
                    deadline=end.isoformat() if end else '')
        elif kind == 'wasac':
            notices = soup.select('tr.job')
            for card in notices:
                cells = [c.get_text(' ',strip=True) for c in card.select('td')]
                if len(cells)<4 or not card.a:
                    continue
                title, _, closing, summary = cells[:4]
                # WASAC mixes dated vacancies with exam results and invitations.
                if re.search(r'short.?list|results?|assessment|selected|interview|internal|exam(?:ination)?|cancel', title+' '+summary,re.I):
                    continue
                if not re.search(r'vacanc|job advert|recruitment notice|call for applications', title, re.I):
                    continue
                end = datetime.strptime(closing.split()[0],'%d/%m/%Y').date()
                if end >= datetime.now(timezone.utc).date():
                    add(title, card.a.get('href'),deadline=end.isoformat(),description=summary)
            empty = bool(notices and soup.select_one('tr.job td a[href]') and 'Deadline' in text)
        elif kind == 'untalent':
            current, expired, boundary = sections(soup)
            for card in current.values():
                a = card.select_one('.job-title a[href]')
                org = card.select_one('.organisation')
                loc = card.select_one('.locations')
                if org and loc:
                    add(a.get_text(' ',strip=True),a['href'],org.get_text(' ',strip=True),
                        loc.get_text(' ',strip=True))
            empty = not current and bool(expired or boundary)
        elif kind == 'ngo':
            for card in soup.select('article.noo_job.job_location-rwanda'):
                a = card.select_one('.loop-item-title a[href]')
                org = card.select_one('.job-company')
                if a and org and card.time:
                    dates = re.findall(r'[A-Za-z]+ \d{1,2}, \d{4}', card.time.get_text(' ',strip=True))
                    end = datetime.strptime(dates[-1],'%B %d, %Y').date().isoformat() if len(dates)==2 else ''
                    add(a.get_text(strip=True), a['href'], org.get_text(strip=True),
                        posted=card.time.get('datetime'),deadline=end)
        elif kind == 'inline':
            for h in soup.select('h3'):
                loc = h.find_next_sibling()
                if loc and loc.name in ('h4','p') and LOCAL.search(loc.get_text()):
                    title = h.get_text(' ',strip=True)
                    # Text fragments point to separate roles sharing a single page.
                    add(title, '#:~:text='+quote(title,safe=''), location='Kigali, Rwanda')
        elif kind == 'sap':
            empty = 'currently no open positions matching' in text.lower()
            if not empty:
                for card in soup.select('tr.data-row'):
                    a = card.select_one('a.jobTitle-link[href]')
                    loc = card.select_one('.jobLocation')
                    if a and loc:
                        place = re.sub(r',\s*RW$',', Rwanda',loc.get_text(' ',strip=True))
                        add(a.get_text(strip=True),a['href'],location=place)
        elif kind == 'air':
            for card in soup.select('.media-center-caption'):
                a = card.select_one('a[href*="/careers/"]')
                if a and card.h3:
                    add(card.h3.get_text(strip=True),a['href'])
        elif kind == 'unicef':
            for card in soup.select('.job-search-results-card'):
                a = card.select_one('h2 a[href]')
                t = card.get_text(' ',strip=True)
                if a and LOCAL.search(t):
                    add(a.get_text(strip=True),a['href'],deadline=closes(t))
        elif kind == 'unjobnet':
            for card in soup.select('.job'):
                a = card.select_one('a[href^="/jobs/detail/"]')
                org = [x.get_text(strip=True) for x in card.select('a[href^="/organizations/"]') if x.text.strip()]
                t = card.get_text(' ',strip=True)
                if a and org and LOCAL.search(t):
                    add(a.get_text(strip=True),a['href'],org[0],deadline=closes(t))
        elif kind == 'jobrwanda':
            for card in soup.select('article.js_result_row'):
                a = card.select_one('.jobTitle a[href*="/jobs/"]')
                loc = card.select_one('.location a[href*="/category/rwanda/"]')
                if a and loc and card.time:
                    snippet = card.select_one('.preview')
                    add(a.get_text(strip=True),a['href'],'Not specified',
                        loc.get_text(strip=True)+', Rwanda',card.time.get('datetime'),
                        description=snippet.get_text(' ',strip=True) if snippet else '')
        else:
            for script in soup.select('script[type="application/ld+json"]'):
                try:
                    payload = json.loads(script.get_text())
                except ValueError:
                    continue
                for job in postings(payload):
                    loc = json.dumps(job.get('jobLocation',{}))
                    if LOCAL.search(loc) or re.search(r'"addressCountry": "RW"',loc):
                        add(job.get('title'),job.get('url'),
                            description=BeautifulSoup(job.get('description') or '', 'html.parser').get_text(' ',strip=True),
                            location='Kigali, Rwanda' if 'Kigali' in loc else 'Rwanda',
                            posted=job.get('datePosted'),
                            deadline=job.get('validThrough'))
            notices = {'greenhills':'There are no current job openings.', 'brd':'There are currently no vacancies','bpr':'No Jobs available at the moment',
                       'adfinance':'No open roles right now','edencare':'do not have any open roles'}
            empty = notices.get(feed['key'],'') in text and feed['key'] in notices
            empty = empty or (kind=='memorial' and 'No positions presently advertised' in text) or (kind=='uok' and 'Vacancies currently unavailable' in text) or (
                kind=='ktrn' and 'No Open Vacancy' in ' '.join(text.split())) or (kind=='reg' and 'No published job notices matched' in text) or (
                kind=='rssb' and 'Showing 0 results of 0' in text)
    if not rows and not empty:
        if kind == 'structured':
            if feed['key']=='rra' and soup.select_one('a[href="https://nom.rra.gov.rw/onlineapp/"]'):
                raise PermissionError('Application form only')
            if 'enable javascript to run this app' in text.lower():
                raise PermissionError('JavaScript required')
        raise ValueError('Review page layout or access')
    return list(rows.values())


def bamboo_details(row, body):
    """Use the public job description only when it matches the listed opening."""
    payload = json.loads(body)
    job = payload.get('result', {}).get('jobOpening') or {}
    link = job.get('jobOpeningShareUrl') or ''
    if link.rstrip('/') != row['source_url'].rstrip('/') or job.get('jobOpeningStatus') != 'Open':
        return False
    text = BeautifulSoup(job.get('description') or '', 'html.parser').get_text(' ', strip=True)
    row['posted_date'] = day(job.get('datePosted'))
    row['experience_years'] = experience(text)
    row['description'] = text[-12000:]
    deadline = stated_deadline(text)
    if pd.notna(deadline):
        row['deadline'] = deadline.date().isoformat()
    return True


def bamboo_rows(rows, cache):
    for row in rows:
        row.update(sector='', experience_years='')
    for row in rows:
        url = row['source_url']
        if not re.fullmatch(r'/careers/\d+', urlsplit(url).path):
            continue
        try:
            final, code, body, _ = read_page(url+'/detail', cache)
            if code in (403,429):
                break
            if code == 200 and final == url+'/detail':
                bamboo_details(row, body)
        except (PermissionError,HTTPError) as exc:
            print('BambooHR detail collection paused:',type(exc).__name__)
            break
        except (ValueError,AttributeError,TypeError):
            continue
    print('BambooHR details:',sum(bool(r['description']) for r in rows),'of',len(rows))
    return rows


def unjobnet_details(row, body):
    """Read only the requested post, excluding recommendations and portal expiry."""
    soup = BeautifulSoup(body, 'html.parser')
    number = row['source_url'].rsplit('-', 1)[-1]
    for script in soup.select('script[type="application/ld+json"]'):
        try:
            data = json.loads(script.get_text())
        except ValueError:
            continue
        for job in postings(data):
            ident = job.get('identifier')
            if not isinstance(ident, dict) or str(ident.get('value')) != number:
                continue
            text = BeautifulSoup(str(job.get('description') or ''), 'html.parser').get_text(' ', strip=True)
            row['posted_date'] = day(str(job.get('datePosted') or '')) or row['posted_date']
            row['description'] = text[-12000:]
            area = soup.select_one('a[title="Area of work"][href^="/jobs/areas-of-work/"]')
            if area:
                row['sector'] = area.get_text(' ',strip=True)[:100]
            basic = re.search(r'\bBasic Requirements\b(.+?)(?:Additional Qualifications|Preferred Qualifications|$)',text,re.I)
            row['experience_years'] = experience(basic[1] if basic else text)
            # validThrough may be a board expiry date, not an application cutoff.
            end = stated_deadline(text)
            if pd.notna(end):
                row['deadline'] = end.date().isoformat()
            return True
    return False


def unjobnet_rows(rows, cache):
    for row in rows:
        row.update(sector='',experience_years='')
    for row in rows:
        url = row['source_url']
        try:
            final, code, body, _ = read_page(url,cache)
        except (PermissionError,HTTPError,ValueError) as exc:
            print('UNjobnet detail collection paused:',type(exc).__name__)
            break
        if code in (403,429):
            break
        if code == 200 and urlsplit(final).path == urlsplit(url).path:
            unjobnet_details(row,body)
    print('UNjobnet detail dates:',sum(bool(r['posted_date']) for r in rows),'of',len(rows))
    return rows


def icims_details(rows, cache):
    for row in rows:
        row['experience_years'] = ''
        url = row['source_url']
        if not re.fullmatch(r'/jobs/\d+/[^/]+/job/?',urlsplit(url).path):
            continue
        try:
            final, code, body, _ = read_page(url+'?in_iframe=1',cache)
        except (PermissionError,HTTPError,ValueError):
            break
        if code in (403,429):
            break
        if code != 200 or urlsplit(final).path != urlsplit(url).path:
            continue
        blocks = BeautifulSoup(body,'html.parser').select('.iCIMS_InfoMsg_Job')
        text = ' '.join(b.get_text(' ',strip=True) for b in blocks)
        if text:
            row['description'] = text[-12000:]
            row['experience_years'] = experience(text)
            end = stated_deadline(text)
            if pd.notna(end):
                row['deadline'] = end.date().isoformat()
    return rows


def collect(feed, saving=False, policy_cache=None):
    url = feed['url']
    if feed['parser']=='akazikose':
        from akazikose import collect_board
        return collect_board(read_page, {} if policy_cache is None else policy_cache)
    if feed['parser']=='rightseat':
        from rightseat import collect_board
        completed = set()
        if saving:
            from db_adapter import SupabaseAdapter
            with SupabaseAdapter() as db:
                db.cursor.execute("""SELECT source_url FROM jobs
                    WHERE source=%s AND length(trim(description))>0""", (feed['key'],))
                completed = {r[0] for r in db.cursor.fetchall()}
        return parse(feed,collect_board(url,completed))
    cache = {} if policy_cache is None else policy_cache
    if feed['parser']=='bnr':
        _,status,data,_=read_page(urljoin(url,'/backend/api/v1/public/publishedJob'),cache)
        if status!=200:
            raise PermissionError(f'HTTP {status}')
        return parse(feed,data)
    if feed['parser']=='bk_roles':
        _, status, data, _ = read_page('https://bk.rw/api/about-careers-open-roles?locale=en&populate=*',cache)
        if status != 200:
            raise PermissionError(f'HTTP {status}')
        return parse(feed,data)
    try:
        final, status, data, headers = read_page(urljoin(url,'/api/jobs') if feed['parser']=='mtn' else url,cache)
    except PermissionError as exc:
        if feed['parser']=='workday_sitemap' and str(exc)=='robots 429':
            from workday_sitemap import cached_postings
            snapshot = cached_postings(feed,datetime.now(timezone.utc))
            if snapshot:
                print('::warning::Workday rate limited. Using verified metadata less than 24 hours old.')
                return parse(feed,snapshot)
        raise
    except (ConnectTimeoutError, ReadTimeoutError):
        # Both hosts publish the same board. Recheck the alternate host's policy.
        if feed['key'] != 'primeinsurance':
            raise
        final, status, data, headers = read_page('https://prime.rw/careers/available-positions',cache)
    if status != 200:
        raise PermissionError(f'HTTP {status}')
    feed = dict(feed,url=final)
    if feed['parser']=='workday_sitemap':
        from workday_sitemap import postings
        return parse(feed,postings(feed,data,read_page,cache))
    if feed['parser']=='icims':
        combined = {}
        for page in range(30):
            for row in parse(feed,data):
                combined[row['source_url']] = row
            soup = BeautifulSoup(data,'html.parser')
            nxt = next((a for a in soup.select('a[href*="pr="]')
                        if 'invisible' not in a.get('class',[]) and a.get_text(strip=True).startswith('Next page')),None)
            if not nxt:
                return icims_details(list(combined.values()),cache)
            dest = urljoin(final,nxt['href'])
            if (urlsplit(dest)[:3]!=urlsplit(final)[:3] or
                    parse_qs(urlsplit(dest).query).get('pr')!=[str(page+1)]):
                raise ValueError('Unexpected iCIMS pagination')
            _,code,data,_ = read_page(dest,cache)
            if code!=200:
                raise PermissionError(f'HTTP {code}')
        raise ValueError('Incomplete iCIMS pages')
    if feed['parser']=='talentsoft':
        first = BeautifulSoup(data,'html.parser')
        label = first.select_one('input[aria-label^="Rwanda ("]')
        count = re.fullmatch(r'Rwanda \((\d+)\)',label['aria-label']) if label else None
        expected = int(count[1]) if count else None
        pages = {}
        for link in first.select('.ts-ol-pagination-list-item__link[href]'):
            target = urljoin(final,link['href'])
            if urlsplit(target)[:3] != urlsplit(final)[:3]:
                raise ValueError('Unexpected board pagination')
            number = int(parse_qs(urlsplit(target).query)['page'][0])
            pages[number] = target
        last = max(pages,default=1)
        if last > 100 or not set(range(2,last+1)).issubset(pages):
            raise ValueError('Incomplete board pagination')
        combined = {}
        for number in range(1,last+1):
            if number>1:
                _,code,data,_ = read_page(pages[number],cache)
                if code!=200:
                    raise PermissionError(f'HTTP {code}')
            for row in parse(feed,data):
                combined[row['source_url']] = row
            if len(combined)==expected:
                break
        if expected is not None and len(combined)!=expected:
            raise ValueError('Incomplete country results')
        return list(combined.values())
    if feed['parser']=='stellar':
        combined = {}
        for page in range(1,11):
            for row in parse(feed,data):
                combined[row['source_url']] = row
            link = BeautifulSoup(data,'html.parser').select_one('link[rel=next][href]')
            if not link:
                return list(combined.values())
            nxt = urljoin(final, f'page/{page+1}/')
            if urljoin(final,link['href']) != nxt:
                raise ValueError('Unexpected pagination')
            _,code,data,_ = read_page(nxt,cache)
            if code!=200:
                raise PermissionError(f'HTTP {code}')
        raise ValueError('Pagination limit')
    if feed['parser']=='bamboo':
        return bamboo_rows(parse(feed,data),cache)
    if feed['parser']=='unjobnet':
        return unjobnet_rows(parse(feed,data),cache)
    if feed['parser'] not in ('ngo','untalent'):
        return parse(feed,data)
    combined = {}
    for number in range(1,11):
        try:
            page = parse(feed,data)
        except ValueError:
            if feed['parser'] != 'ngo':
                raise
            # The location archive sometimes ends with an empty page.
            fallback = 'https://ngojobsinafrica.com/jobs/?search_keywords=Rwanda'
            dest,code,body,_ = read_page(fallback,cache)
            if code != 200:
                raise PermissionError(f'HTTP {code}')
            page = parse(dict(feed,url=dest),body)
            for row in page:
                combined[row['source_url']] = row
            break
        for row in page:
            combined[row['source_url']] = row
        if feed['parser']=='untalent' and sections(BeautifulSoup(data,'html.parser'))[2]:
            break
        if number==10:
            break
        path = f"page/{number+1}/" if feed['parser']=='ngo' else f"?page={number+1}"
        nxt = urljoin(final,path)
        if not any(urljoin(final,a['href'])==nxt for a in BeautifulSoup(data,'html.parser').select('a[href]')):
            break
        _,code,data,_ = read_page(nxt,cache)
        if code!=200:
            raise PermissionError(f'HTTP {code}')
    return list(combined.values())


def save(feed, rows, error, direct):
    from db_adapter import SupabaseAdapter
    key = feed['key']
    with SupabaseAdapter() as db:
        if not rows:
            run = db.start_run(key)
            db.complete_run(run,0,0,0,error)
            return 0
        if key == 'unjobnet' or feed.get('parser') == 'bamboo':
            for row in rows:
                if not row['posted_date'] and not row['description']:
                    continue
                db.cursor.execute("""
                    UPDATE jobs SET posted_date=COALESCE(posted_date,%s::date),
                        deadline=COALESCE(deadline,%s::date),
                        sector=COALESCE(NULLIF(sector,''),%s),
                        experience_years=COALESCE(NULLIF(experience_years,''),%s),
                        description=COALESCE(NULLIF(description,''),%s)
                    WHERE source=%s AND source_url=%s AND
                        ((posted_date IS NULL AND %s::date IS NOT NULL) OR (deadline IS NULL AND %s::date IS NOT NULL) OR (COALESCE(description,'')='' AND %s<>'')
                        OR (COALESCE(sector,'')='' AND %s<>'')
                        OR (COALESCE(experience_years,'')='' AND %s<>''))
                    """,(row['posted_date'] or None,row['deadline'] or None,row['sector'],
                         row['experience_years'],row['description'],key,row['source_url'],
                         row['posted_date'] or None,row['deadline'] or None,row['description'],row['sector'],row['experience_years']))
        if key == 'rightseat' or feed.get('parser') == 'icims':
            # Later runs can fill in previously rate-limited details.
            for row in rows:
                if row['description']:
                    db.cursor.execute("""
                        UPDATE jobs SET
                            description=COALESCE(NULLIF(description,''),%s),
                            posted_date=COALESCE(posted_date,%s::date),
                            deadline=COALESCE(deadline,%s::date)
                        WHERE source=%s AND source_url=%s
                          AND (description IS NULL OR description='' OR
                               (deadline IS NULL AND %s::date IS NOT NULL))
                    """,(row['description'],row['posted_date'] or None,row['deadline'] or None,
                         key,row['source_url'],row['deadline'] or None))
        if key == 'mtn':
            # Upgrade old board links in place and refresh direct records by job ID.
            for row in rows:
                db.cursor.execute("""UPDATE jobs SET source_url=%(source_url)s,
                    source_job_id=%(source_job_id)s, description=%(description)s,
                    posted_date=%(posted_date)s::date, deadline=%(deadline)s::date,
                    experience_years=%(experience_years)s, sector=%(sector)s,
                    job_level=%(job_level)s, employment_type=%(employment_type)s,
                    title=%(title)s, company=%(company)s
                    WHERE source='mtn' AND (source_url=%(source_url)s OR
                     (title=%(title)s AND company=%(company)s AND deadline=%(deadline)s::date
                      AND source_url LIKE 'https://careers.mtn.co.rw/#:~:text=%%'
                      AND NOT EXISTS (SELECT 1 FROM jobs WHERE source_url=%(source_url)s)))""",row)
        # Direct feeds run before aggregators. Prefer an exact employer match
        # observed in this batch over the portal copy, even without a deadline.
        db.cursor.execute("""SELECT source_url, lower(title), lower(company), deadline
                            FROM jobs WHERE is_active OR deadline >= CURRENT_DATE""")
        known = db.cursor.fetchall()
        urls = {x[0] for x in known}
        pairs = {(t,c,str(d)) for _,t,c,d in known if d and c and c!='not specified'}
        fresh = []
        rows_seen = len(rows)
        if key == 'akazikose':
            from akazikose import matches
            rows = [row for row in rows if not matches(row,known)]
            print('Akazi Kose overlaps skipped:',rows_seen-len(rows))
        for row in rows:
            pair = (row['title'].lower(),row['company'].lower(),row['deadline'])
            if feed['kind']=='Portal' and pair[:2] in direct:
                print('Matched direct listing',direct[pair[:2]],row['source_url'])
                continue
            if row['source_url'] in urls or pair in pairs:
                continue
            if pair[2] and pair[1]!='not specified':
                pairs.add(pair)
            fresh.append(row)
        if not fresh:
            db.complete_run(db.start_run(key),rows_seen,0,0)
            return 0
        stats = db.save_jobs_from_dataframe(pd.DataFrame(fresh),key,observed=rows_seen)
        return stats['new']


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--save',action='store_true')
    parser.add_argument('--source',help='Comma-separated feed keys')
    parser.add_argument('--batch', choices=['Portal','Employer','retry','all'], default='all')
    args = parser.parse_args()
    from collection_checks import due, failed_sources
    failed = failed_sources() if args.batch != 'all' else set()
    selected = set(args.source.split(',')) if args.source else set()
    if selected - {f['key'] for f in records('feeds')}:
        parser.error('Unknown source key')
    attempted = total = failures = successful = 0
    direct = {}
    policy_cache = {}
    for feed in sorted(records('feeds'),key=lambda f:f['kind']):
        if selected and feed['key'] not in selected:
            continue
        if not due(feed['key'],feed['kind'],args.batch,failed):
            continue
        attempted += 1
        rows, error = [], None
        try:
            rows = collect(feed, saving=args.save, policy_cache=policy_cache)
        except (ValueError,PermissionError) as e:
            error = str(e) if isinstance(e,PermissionError) else 'Review page layout or access'
        except Exception as e:
            error = type(e).__name__
        try:
            new = save(feed,rows,error,direct) if args.save else 0
            if feed['kind']=='Employer':
                for row in rows:
                    direct[(row['title'].lower(),row['company'].lower())] = row['source_url']
        except Exception as e:
            print(feed['key'],'Database error',type(e).__name__)
            failures += 1
            continue
        total += len(rows)
        successful += int(not error)
        print(feed['key'],error or 'OK',len(rows),'found',new,'new',flush=True)
        if error:
            print('::warning::'+feed['name']+' — '+error)
    print('Total listings observed:',total)
    if not attempted:
        print('No sources due')
        return
    if not successful or failures or (args.batch == 'all' and not args.source and not total):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
