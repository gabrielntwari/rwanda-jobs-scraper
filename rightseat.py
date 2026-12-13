"""Read Right Seat's public Manatal board, including cards with no city."""
import json
import re
import time
from datetime import datetime
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from discover import fetch, permitted


def application_date(text):
    # Manatal validThrough can be later than the employer's application cutoff.
    text = ' '.join(text.split())
    match = re.search(
        r'(?:not later than|no later than|application deadline|deadline for applications|apply by)'
        r'\s*(?:is\s*)?:?\s*(\d{1,2})(?:st|nd|rd|th)?\s*([a-z]+)\s*,?\s*(\d{4})\b',
        text, re.I)
    if match:
        for fmt in ('%d %B %Y','%d %b %Y'):
            try:
                return datetime.strptime(' '.join(match.groups()),fmt).date().isoformat()
            except ValueError:
                continue
    return ''


def cards(base, body, page):
    soup = BeautifulSoup(body, 'html.parser')
    rows = {}
    for card in soup.select('article.job-card'):
        a = card.select_one('.title-wrap a[href]')
        if not a or not re.fullmatch(r'/jobs/[a-zA-Z0-9-]+', a['href']):
            continue
        link = urljoin(base,a['href'])
        title = ' '.join(a.stripped_strings)
        employer = 'Not specified'
        match = re.match(r'^(WASAC|RAIA)\s*-\s*(.+)',title,re.I)
        if match:
            employer, title = match[1].upper(), match[2]
        location = card.get_text(' ',strip=True).split('Apply now',1)[-1].split('Refer')[0].strip(' -')
        # These two Rwanda institutions also publish cards without a city.
        if not location and match:
            location = 'Rwanda'
        if not re.search(r'\b(Kigali|Rwanda)\b',location,re.I):
            continue
        rows[link] = dict(href=link,title=title,company=employer,location=location)
    next_page = any(urljoin(base,a['href']) == f'{base}?page={page+1}'
                    for a in soup.select('a[href]'))
    return rows,next_page


def listings(base, read, completed=()):
    rows = {}
    for page in range(1,51):
        body = read(base if page == 1 else f'{base}?page={page}')
        current, more = cards(base,body,page)
        rows.update(current)
        if not more:
            break
    # Collect all listing pages before optional enrichment. Stop on rate limits.
    for link, row in rows.items():
        if link in completed:
            continue
        try:
            soup = BeautifulSoup(read(link),'html.parser')
            for script in soup.select('script[type="application/ld+json"]'):
                job = json.loads(script.get_text())
                if not isinstance(job,dict) or job.get('@type')!='JobPosting':
                    continue
                text = BeautifulSoup(job.get('description') or '', 'html.parser').get_text(' ',strip=True)
                row.update(description=text,posted=job.get('datePosted'),deadline=application_date(text))
                break
        except Exception as exc:
            print('Right Seat detail collection paused:',type(exc).__name__)
            break
    print('Right Seat detail pages read:',sum(bool(r.get('description')) for r in rows.values()))
    return list(rows.values())


def collect_board(base, completed=()):
    cache = {}
    def read(url):
        time.sleep(max(2,permitted(url,cache)))
        status, body, _ = fetch(url)
        if status != 200:
            raise PermissionError(f'HTTP {status}')
        return body
    return listings(base,read,completed)
