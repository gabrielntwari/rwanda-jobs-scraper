"""Retire confirmed board closures before publishing the public feed."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from zoneinfo import ZoneInfo
import csv
from pathlib import Path
import os
import re
import time
import requests
from bs4 import BeautifulSoup

from mail_db import database
from untalent_board import BOARD, board_status

JOB = re.compile(r'https://(?:www\.)?jobinrwanda\.com/(?:index\.php/)?job/[\w%-]+/?')
UN_JOB = re.compile(r'https://untalent\.org/jobs/[\w%-]+/?')
MTN_REPOST = re.compile(r'https://www\.job-rwanda\.com/jobs/[\w-]+/[\w-]+-job-at-mtn-rwanda-\d+/?')
CLOSED = re.compile(r'>\s*The advert you are trying to view has expired\.\s*<', re.I)


def check(url):
    if not (JOB.fullmatch(url) or UN_JOB.fullmatch(url) or MTN_REPOST.fullmatch(url)):
        return None
    try:
        response = requests.get(url, timeout=(4, 8), allow_redirects=False)
        if response.status_code in (200,403) and 'text/html' in response.headers.get('Content-Type', ''):
            if MTN_REPOST.fullmatch(url):
                if response.status_code != 200:
                    return None
                text = ' '.join(BeautifulSoup(response.content,'html.parser').stripped_strings)
                # Related vacancies below the description have their own dates.
                header = re.split(r'JOB DETAILS|Related Jobs',text,1,flags=re.I)[0]
                match = re.search(r'Jobs at:\s*MTN Rwanda\s+Deadline of this Job:\s*(?:\w+, )?(\w+ \d{1,2},? \d{4})',header,re.I)
                if not match:
                    return None
                try:
                    end = datetime.strptime(match[1].replace(',',''),'%B %d %Y').date()
                except ValueError:
                    return None
                return end < datetime.now(ZoneInfo('Africa/Kigali')).date()
            if UN_JOB.fullmatch(url):
                if response.status_code!=200:
                    return None
                if re.search(r'This opening is not available anymore\.', response.text,re.I):
                    return True
                return False if 'Open application form' in response.text else None
            if CLOSED.search(response.text):
                return True
            if response.status_code == 200:
                return False
    except requests.RequestException:
        pass
    return None


def previously_confirmed(row, checks):
    """Apply a recorded closure only to a listing already seen at check time."""
    checked = checks.get(row['source_url'])
    seen = row['scraped_at']
    if not checked or not seen:
        return False
    if not seen.tzinfo:
        seen = seen.replace(tzinfo=ZoneInfo('UTC'))
    return seen <= checked <= datetime.now(ZoneInfo('UTC'))


def refresh():
    local = datetime.now(ZoneInfo('Africa/Kigali'))
    # Check closing-day adverts on every export and rotate through others.
    with database() as cur:
        cur.execute("""SELECT id, source_url, deadline, scraped_at FROM jobs
            WHERE source IN ('jobinrwanda','untalent','jobrwanda') AND is_active
            AND (deadline >= %s OR (deadline IS NULL AND scraped_at >= now()-interval '32 days'))
            ORDER BY deadline NULLS LAST""", (local.date(),))
        candidates = [r for r in cur if JOB.fullmatch(r['source_url'] or '') or UN_JOB.fullmatch(r['source_url'] or '') or MTN_REPOST.fullmatch(r['source_url'] or '')]
    urls = list(dict.fromkeys(r['source_url'] for r in candidates))
    urgent = [r['source_url'] for r in candidates if str(r['deadline'])[:10] == local.date().isoformat()]
    urgent.extend(u for u in urls if MTN_REPOST.fullmatch(u))
    batch = list(dict.fromkeys(urgent + urls[local.hour % 12::12]))[:36]
    manual = os.environ.get('FULL_ADVERT_CHECK') == '1'
    if manual:
        batch = list(dict.fromkeys(urgent + sorted(urls,key=lambda u:not UN_JOB.fullmatch(u))))[:240]
    start = time.monotonic()
    def probe(url):
        if time.monotonic()-start > (270 if manual else 90):
            return None
        time.sleep(0.5)
        return check(url)
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = dict(zip(batch, pool.map(probe, batch)))
    # The board labels expired cards even when individual pages still
    # display an Apply button. Absence from this page proves nothing.
    if any(UN_JOB.fullmatch(u) for u in urls):
        try:
            page = requests.get(BOARD,timeout=(4,10),allow_redirects=False)
            if page.status_code==200:
                current, expired = board_status(page.content)
                for url in expired:
                    results[url] = True
                for url in current:
                    results.setdefault(url,False)
        except requests.RequestException:
            pass
    # Public-page checks from a separate run can cover boards unreachable
    # by the hosted runner. A newer live response takes precedence.
    with Path('registry/closure_checks.csv').open() as stream:
        checks = {row['source_url']:datetime.fromisoformat(row['confirmed_closed_utc'])
                  for row in csv.DictReader(stream)}
    closed = [r for r in candidates if results.get(r['source_url']) is True
              or (results.get(r['source_url']) is None and previously_confirmed(r,checks))]
    print('Advert checks:',len(batch),'unconfirmed:',sum(v is None for v in results.values()))
    if closed:
        with database() as cur:
            for r in closed:
                cur.execute("""UPDATE jobs SET is_active=FALSE WHERE source IN ('jobinrwanda','untalent','jobrwanda')
                    AND is_active AND id=%(id)s AND source_url=%(source_url)s
                    AND scraped_at IS NOT DISTINCT FROM %(scraped_at)s
                    AND deadline IS NOT DISTINCT FROM %(deadline)s""", r)
                if cur.rowcount:
                    print('Archived expired advert:',r['source_url'])


if __name__ == '__main__':
    refresh()
