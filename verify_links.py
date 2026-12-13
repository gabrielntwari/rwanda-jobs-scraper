"""Verify discovered HTTPS links without promoting them into the importer."""
import base64
import csv
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
from discover import CAREERS, fetch, permitted


def inspect(link):
    try:
        time.sleep(permitted(link))
        status, data, headers = fetch(link)
        if status != 200 or 'html' not in headers.get('content-type', ''):
            return f'HTTP {status}'
        soup = BeautifulSoup(data, 'html.parser')
        if any('JobPosting' in s.get_text() for s in soup.select('script[type="application/ld+json"]')):
            return 'Job schema detected'
        heading = ' '.join(el.get_text(' ',strip=True) for el in soup.select('title,h1,h2'))
        if CAREERS.search(heading):
            return 'Career heading'
        return 'Review content'
    except PermissionError as exc:
        return str(exc)
    except Exception as exc:
        return type(exc).__name__


if __name__ == '__main__':
    hosts = {}
    for file in Path('.').glob('checks-*.jsonl'):
        for line in file.read_text().splitlines():
            row = json.loads(line)
            if row['links']:
                hosts[row['host']] = row['links'][0].strip()
    if not hosts:
        with open('registry/discovery.csv') as f:
            hosts = {r['host']:r['candidate_link'] for r in csv.DictReader(f) if r['candidate_link']}
    # One target per host avoids bursts against shared recruitment platforms.
    targets = {urlsplit(u).hostname:u for u in hosts.values()}
    with ThreadPoolExecutor(6) as pool, open('verified.jsonl','w') as out:
        for link,result in zip(targets.values(),pool.map(inspect,targets.values())):
            line = json.dumps([link,result])
            print(line,file=out)
            print('LINK_CHECK',base64.b64encode(line.encode()).decode())
