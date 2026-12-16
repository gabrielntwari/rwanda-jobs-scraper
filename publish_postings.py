"""Cache only public posting text and source metadata for matching at display time."""
import json
import re
import sys
import time
from pathlib import Path

import requests


def extract(html):
    raw = re.search(r'<script type="application/ld\+json">(.*?)</script>', html, re.S | re.I)[1]
    data = json.loads(raw, strict=False)
    body = re.search(r'<\?xml encoding="utf-8" \?><html><body>(.*?)</body>', html, re.S | re.I)[1]
    description = re.sub(r'</(?:p|li|h[1-6]|div)>|<br\s*/?>', '\n', body, flags=re.I)
    address = data['jobLocation']['address']
    return {**{key:data[key] for key in ('@type','title','url','datePosted','validThrough')},
            'hiringOrganization':{'name':data['hiringOrganization']['name']},
            'jobLocation':{'address':{key:address[key] for key in ('addressLocality','addressCountry')}},
            'description':re.sub('<[^>]*>', '', description).strip()}


def publish(folder):
    postings = {}
    start = time.monotonic()
    for row in json.loads((folder/'jobs.json').read_text())['rows']:
        url = row['source_url']
        if time.monotonic()-start > 150:
            break
        if not (row['category']=='Employment' and row['company'] and row['deadline']
                and re.fullmatch(r'https://jobnziza\.com/read_job_post/[\w-]+', url)):
            continue
        try:
            response = requests.get(url, timeout=6, allow_redirects=False)
            response.raise_for_status()
            entry = extract(response.content.decode('utf-8'))
            if entry['url']==url and 500 <= len(entry['description']) <= 80000:
                postings[url] = entry
        except (requests.RequestException, ValueError, TypeError, KeyError, IndexError):
            print('Could not confirm', url)
        time.sleep(0.5)
    print('Source descriptions collected',len(postings))
    (folder/'postings.json').write_text(json.dumps(postings,ensure_ascii=False))


if __name__=='__main__':
    publish(Path(sys.argv[1]))
