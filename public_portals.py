"""Public portal adapters. Require location evidence before emitting any listing."""
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html import unescape
import json
import re
from xml.etree import ElementTree as ET
from bs4 import BeautifulSoup

KINDS = {'jobgether','remote4africa','jobicy','remoteok','workingnomads','arbeitnow',
         'wwr','jobspresso','opportunities'}
WORLD = 'Remote · Worldwide'
LOCAL = 'Remote · Rwanda eligible'


def location(text):
    if re.search(r'\b(?:Rwanda|Kigali)\b',text,re.I):
        return LOCAL
    if text.strip().casefold() in {'worldwide','anywhere in the world','global','anywhere'}:
        return WORLD
    return ''


def collect_portal(kind,data,add):
    if kind in ('jobgether','remote4africa'):
        soup = BeautifulSoup(data,'html.parser')
        if kind=='jobgether':
            cards=soup.select('#open-roles article')
            for card in cards:
                a=card.select_one('h3 a[href^="/offer/"]')
                org=card.select_one('p a')
                if a and org and re.search(r'Remote from Rwanda\b',card.get_text(' ',strip=True),re.I):
                    add(a.get_text(' ',strip=True),a['href'],org.get_text(' ',strip=True),LOCAL)
        else:
            cards=soup.select('.job-row')
            for card in cards:
                a=card.select_one('a.job-row__title[href]')
                org=card.select_one('.job-row__company')
                places=[location(p.get_text(' ',strip=True)) for p in card.select('.job-pill')]
                if a and org and any(places):
                    add(a.get_text(' ',strip=True),a['href'],org.get_text(' ',strip=True),
                        LOCAL if LOCAL in places else WORLD,card.time.get('datetime') if card.time else '')
        if not cards:
            raise ValueError('Missing remote job cards')
        return
    if kind in ('wwr','jobspresso'):
        if b'<!DOCTYPE' in (data if isinstance(data,bytes) else data.encode()).upper():
            raise ValueError('Unexpected RSS doctype')
        items=ET.fromstring(data).findall('./channel/item')
        if not items:
            raise ValueError('Missing RSS items')
        for item in items:
            title=item.findtext('title') or ''
            published=parsedate_to_datetime(item.findtext('pubDate')).date().isoformat()
            end=item.findtext('expires_at')
            deadline=parsedate_to_datetime(end).date().isoformat() if end else ''
            if deadline and deadline<datetime.now(timezone.utc).date().isoformat():
                continue
            if kind=='wwr':
                company,sep,role=title.partition(': ')
                if not sep:
                    continue
                loc=location(item.findtext('region') or '')
                if item.findtext('country'):
                    loc=location(item.findtext('country'))
            else:
                credit=item.findtext('{http://purl.org/dc/elements/1.1/}creator') or ''
                company,_,place=unescape(credit).partition('<br>')
                loc=location(place.lstrip('⚲ '))
                role=title
            if loc:
                add(role,item.findtext('link'),company,loc,published,deadline)
        return
    payload=json.loads(data)
    if kind=='opportunities':
        if not isinstance(payload,list):
            raise ValueError('Unexpected WordPress feed')
        for post in payload:
            title=BeautifulSoup(post['title']['rendered'],'html.parser').get_text(' ',strip=True)
            if location(title)==LOCAL:
                add(title,post['link'],'Not specified','Rwanda',post['date'])
        return
    jobs=payload['jobs'] if kind=='jobicy' else payload['data'] if kind=='arbeitnow' else payload
    if not isinstance(jobs,list):
        raise ValueError('Unexpected job list')
    for job in jobs:
        if kind=='remoteok' and 'legal' in job:
            continue
        loc=location(job.get('jobGeo') or job.get('location') or '')
        if not loc:
            continue
        if kind=='arbeitnow':
            if not job['remote'] and loc==WORLD:
                continue
            if not job['remote']:
                loc=job['location']
            published=datetime.fromtimestamp(job['created_at'],timezone.utc).date().isoformat()
        else:
            published=job.get('date') or job.get('pubDate') or job.get('pub_date')
        title=job.get('jobTitle') or job.get('position') or job['title']
        company=job.get('company') or job.get('companyName') or job['company_name']
        add(unescape(title),job['url'],unescape(company),loc,published)
