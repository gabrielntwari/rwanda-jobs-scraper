"""Read UN Talent's current and archived sections in document order."""
import re
from urllib.parse import urljoin
from bs4 import BeautifulSoup

BOARD = 'https://untalent.org/jobs/in-anything/contract-all/rwanda'
BOUNDARY = re.compile(r'\bonly\s+expired\s+jobs\b',re.I)


def sections(soup):
    current, expired = {}, set()
    archive = False
    for tag in soup.select('.job-card-meta, .card:not(.job-card), b, strong'):
        if 'job-card-meta' not in tag.get('class',()):
            if not tag.select_one('.job-card-meta') and BOUNDARY.search(tag.get_text(' ',strip=True)):
                archive = True
            continue
        link = tag.select_one('.job-title a[href]')
        if not link:
            continue
        url = urljoin(BOARD,link['href'])
        deadline = tag.parent.select_one('.deadline')
        passed = deadline and 'deadline passed' in deadline.get_text(' ',strip=True).lower()
        if archive or passed:
            expired.add(url)
        else:
            current[url] = tag
    return current, expired - current.keys(), archive


def board_status(html):
    current, expired, _ = sections(BeautifulSoup(html,'html.parser'))
    return set(current), expired
