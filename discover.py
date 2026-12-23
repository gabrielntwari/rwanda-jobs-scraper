"""Public homepage discovery. No database credentials or automatic enrollment."""
import argparse
import csv
import ipaddress
import json
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from urllib.robotparser import RobotFileParser

import certifi
import urllib3
from bs4 import BeautifulSoup

AGENT = 'RwandaJobsDirectory/1.0 (+https://github.com/gabrielntwari/rwanda-jobs-scraper)'
CAREERS = re.compile(r'\b(careers?|vacanc(?:y|ies)|jobs?|join (our team|us)|work (with|for) us|recruitment|open (roles|positions)|emplois?|recrutement|akazi)\b', re.I)
ATS = ('greenhouse.io', 'lever.co', 'myworkdayjobs.com', 'smartrecruiters.com',
       'workable.com', 'ashbyhq.com', 'bamboohr.com', 'oraclecloud.com',
       'talent-soft.com', 'breezy.hr', 'icims.com', 'careers-page.com',
       'odoo.com', 'zohorecruit.com', 'successfactors.com', 'jobvite.com',
       'recruitee.com', 'teamtailor.com', 'myworkdaysite.com')


def records(name):
    with Path('registry', name+'.csv').open() as f:
        return list(csv.DictReader(f))


def public_ip(host):
    if not re.fullmatch(r'[a-z0-9.-]+\.[a-z]{2,}', host):
        raise ValueError('Invalid hostname')
    ips = [ipaddress.ip_address(i[4][0]) for i in socket.getaddrinfo(
        host, 443, type=socket.SOCK_STREAM)]
    if not ips or any(not i.is_global or i.is_multicast for i in ips):
        raise ValueError('Nonpublic address')
    return str(ips[0])


def fetch(url):
    """Pin DNS, verify the requested certificate and reject redirects."""
    u = urlsplit(url)
    if u.scheme != 'https' or u.netloc != u.hostname:
        raise ValueError('HTTPS host required')
    host = u.hostname
    pool = urllib3.HTTPSConnectionPool(public_ip(host), server_hostname=host,
        assert_hostname=host, cert_reqs='CERT_REQUIRED', ca_certs=certifi.where(),
        timeout=urllib3.Timeout(connect=15, read=35) if host in ('opportunitydesk.org','mucuruzi.com','akazikose.com','www.wasac.rw','www.bk.rw','prime.rw','www.prime.rw','www.rra.gov.rw') else urllib3.Timeout(connect=4, read=6))
    try:
        r = pool.urlopen('GET', u.path + ('?'+u.query if u.query else ''),
            headers={'Host':host,'User-Agent':AGENT,'Accept-Encoding':'identity'},
            redirect=False, retries=urllib3.Retry(total=1, connect=1, read=0) if host=='akazikose.com' else False, preload_content=False)
        limit = 5_000_000 if host == 'www.arbeitnow.com' else 2_000_000
        return r.status, r.read(limit, decode_content=False), r.headers
    finally:
        pool.close()


def redirect(url, headers):
    target = urlsplit(urljoin(url, headers.get('location','')))
    if (target.scheme != 'https' or target.netloc != target.hostname or
            target.hostname.removeprefix('www.') != urlsplit(url).hostname.removeprefix('www.')):
        raise PermissionError('External redirect')
    return target._replace(fragment='').geturl()


def permitted(url, cache=None):
    root = urljoin(url, '/robots.txt')
    if cache is not None and root in cache:
        code, data, _ = cache[root]
    else:
        policy = root
        for _ in range(4):
            code, data, headers = fetch(policy)
            if code not in (301,302,303,307,308):
                break
            policy = redirect(policy, headers)
            if urlsplit(policy).path != '/robots.txt':
                raise PermissionError('robots redirect')

        if cache is not None:
            cache[root] = code, data, headers
    if code in (404, 410):
        return 1
    # BK renders a Next.js locale placeholder for the missing robots file.
    # Continue parsing any directives below, and reject all other HTML.
    placeholder = (root == 'https://bk.rw/robots.txt' and
                   data.startswith(b'<!DOCTYPE html><html lang="robots.txt"') and
                   b'/_next/static/' in data and b'user-agent:' not in data.lower())
    if code != 200 or (not placeholder and b'<html' in data[:500].lower()):
        raise PermissionError(f'robots {code}')
    rules = RobotFileParser(root)
    rules.parse(data.decode('utf8','replace').splitlines())
    delay = rules.crawl_delay(AGENT) or 1
    rate = rules.request_rate(AGENT)
    if rate:
        delay = max(delay, rate.seconds / rate.requests)
    if not rules.can_fetch(AGENT,url) or delay > 15:
        raise PermissionError('robots policy')
    return delay


def read_page(url, cache=None):
    cache = {} if cache is None else cache
    for _ in range(4):
        time.sleep(permitted(url,cache))
        code, body, headers = fetch(url)
        if code not in (301,302,303,307,308):
            return url,code,body,headers
        url = redirect(url,headers)
    raise PermissionError('Redirect limit')


def links(data, url):
    html = BeautifulSoup(data, 'html.parser')
    root = urlsplit(url).hostname.removeprefix('www.')
    found = []
    for a in html.select('a[href]'):
        if not CAREERS.search(a.get_text(' ',strip=True) or a.get('aria-label','')):
            continue
        target = urlsplit(urljoin(url,a['href']))
        h = target.hostname or ''
        if target.scheme != 'https' or target.netloc != h or len(target.path)>240:
            continue
        if h.removeprefix('www.') != root and not h.endswith('.'+root) and not any(
                h == site or h.endswith('.'+site) for site in ATS):
            continue
        clean = target._replace(query='',fragment='').geturl()
        if clean.rstrip('/') != url.rstrip('/') and clean not in found:
            found.append(clean)
    return found[:3]


def check(row):
    url = 'https://'+row['host']+'/'
    result = dict(host=row['host'], links=[])
    try:
        url, code, body, headers = read_page(url)
        if code == 200 and 'html' in headers.get('content-type',''):
            result['links'] = links(body,url)
            result['status'] = 'Review links' if result['links'] else 'No link detected'
        else:
            result['status'] = f'HTTP {code}'
    except PermissionError as e:
        result['status'] = str(e)
    except Exception as e:
        result['status'] = type(e).__name__
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--part', type=int, default=0)
    parser.add_argument('--parts', type=int, default=1)
    args = parser.parse_args()
    assert 0 <= args.part < args.parts
    sites = {r['host']:r for k in ['portals','candidates'] for r in records(k)}
    batch = list(sites.values())[args.part::args.parts]
    with ThreadPoolExecutor(6) as pool, open(f'checks-{args.part}.jsonl','w') as out:
        for item in pool.map(check, batch):
            print(json.dumps(item), file=out, flush=True)
    # Keep machine-readable outcomes in the run log as well as the artifact.
    import base64
    for path in Path('.').glob('**/checks-*.jsonl'):
        for line in path.read_bytes().splitlines():
            print('DIRECTORY_RESULT', base64.b64encode(line).decode())
