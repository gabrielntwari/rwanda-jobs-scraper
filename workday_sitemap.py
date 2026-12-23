"""Collect public Rwanda vacancies from the employer's Workday sitemap."""
import json
import re
from datetime import date, timedelta
from urllib.parse import urlsplit
from xml.etree import ElementTree
from bs4 import BeautifulSoup


def postings(feed, data, read, cache):
    base = urlsplit(feed['url'])
    site = base.path.split('/')[1]
    tenant = base.hostname.split('.')[0]
    root = ElementTree.fromstring(data)
    links = root.findall('{*}url/{*}loc')
    if not links:
        raise ValueError('Missing Workday sitemap entries')
    jobs = []
    for loc in links:
        url = urlsplit(loc.text)
        if url.netloc != base.netloc or url.scheme!='https' or not url.path.startswith('/'+site+'/job/'):
            continue
        _,_,_,place,slug = url.path.split('/',4)
        if not re.search(r'\b(?:Rwanda|Kigali)\b',place,re.I):
            continue
        api = f'https://{base.netloc}/wday/cxs/{tenant}{url.path}'
        _,code,body,_ = read(api,cache)
        if code in (404,410):
            continue
        if code!=200:
            raise PermissionError(f'Workday HTTP {code}')
        item = json.loads(body)['jobPostingInfo']
        if not item.get('canApply') or not item.get('posted'):
            continue
        if item.get('jobPostingId')!=slug or item.get('jobPostingSiteId')!=site:
            raise ValueError('Unexpected Workday requisition')
        # Workday removes the posting on endDate. Use the last full application day.
        end = date.fromisoformat(item['endDate'])-timedelta(days=1) if item.get('endDate') else None
        jobs.append(dict(title=item['title'],href=loc.text,location=item['location'],
                         posted=item.get('startDate',''),deadline=end.isoformat() if end else '',
                         description=BeautifulSoup(item['jobDescription'],'html.parser').get_text(' ',strip=True)))
    return jobs


def cached_postings(feed, now):
    """Use only recently checked, still-open metadata for this Workday site."""
    from pathlib import Path
    from datetime import datetime
    path = Path(__file__).with_name('registry')/'workday_snapshot.json'
    if not path.exists():
        return []
    data = json.loads(path.read_text())
    age = now - datetime.fromisoformat(data['checked'])
    if data['site']!=feed['url'] or not timedelta(0)<=age<timedelta(days=1):
        return []
    return [r for r in data['rows'] if r['deadline'] and date.fromisoformat(r['deadline'])>=now.date()]
