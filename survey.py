"""Weekly public career-page assessment. No credentials or writes to jobs."""
import base64
import json
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin,urlsplit
from bs4 import BeautifulSoup
from discover import records,read_page,links,ATS

LOCAL = re.compile(r'\b(?:Rwanda|Kigali)\b',re.I)
ROLES = re.compile(r'/(?:jobs?|positions?|vacancies|careers?|openings?|recruitment)/[^/?#]+',re.I)


WATCH = {'www.aglgroup.com':'https://www.aglgroup.com/'}


for entry in records('employer_links'):
    url = entry['careers'] or entry['website']
    if url:
        WATCH.setdefault(urlsplit(url).hostname, url)


def watch_pages():
    # A shared domain may host several distinct recruiting pages.
    urls = dict.fromkeys(WATCH.values())
    for entry in records('employer_links'):
        if entry['careers']:
            urls[entry['careers']] = None
    return [(urlsplit(url).hostname,url) for url in urls]


def targets():
    portals = {r['host']:'https://'+r['host']+'/' for r in records('portals')}
    problems = {urlsplit(r['url']).hostname:r['url'] for r in records('feeds')
                if r['key'] in ('digitaline','rdb','bnr','bk','rra','mtn','wasac')}
    sites = {}
    for r in records('discovery'):
        host = r['host']
        sites[host] = r['candidate_link'] or 'https://'+host+'/'
    return {**portals,**sites,**WATCH,**problems}


def assess(url,body):
    soup = BeautifulSoup(body,'html.parser')
    roles, platforms, local = set(),set(),set()
    for a in soup.select('a[href],iframe[src],script[src]'):
        u = urlsplit(urljoin(url,a.get('href') or a.get('src')))
        if u.scheme!='https' or u.netloc!=u.hostname or not u.hostname:
            continue
        safe = u._replace(query='',fragment='').geturl().strip()
        if len(safe)>240 or any(c.isspace() for c in safe):
            continue
        if any(u.hostname.endswith('.'+x) for x in ATS):
            platforms.add(safe)
        if u.hostname!=urlsplit(url).hostname:
            continue
        if ROLES.search(u.path):
            roles.add(safe)
        if LOCAL.search(a.get_text(' ',strip=True)+' '+u.path) and ROLES.search(u.path):
            local.add(safe)
    markup = len([s for s in soup.select('script[type="application/ld+json"]') if 'JobPosting' in s.text])
    status = ('Job schema' if markup else 'Rwanda links' if local else 'Recruitment system'
              if platforms else 'Possible roles' if roles else 'Page only')
    return dict(status=status,markup=markup,roles=len(roles),local=sorted(local)[:5],
                ats=sorted(platforms)[:2],careers=links(body,url)[:2])


def investigate(item):
    host,url=item
    result=dict(host=host,requested=url)
    try:
        cache={}
        final,code,body,headers = read_page(url,cache)
        if code!=200 or 'html' not in headers.get('content-type',''):
            raise PermissionError(f'HTTP {code}')
        data=assess(final,body)
        if data['careers']:
            result['candidates'] = [
                u for u in data['careers'] if not urlsplit(u).query and len(u)<300]
        if urlsplit(url).path=='/' and data['careers'] and data['status']=='Page only':
            dest=data['careers'][0]
            if urlsplit(dest).hostname==urlsplit(final).hostname:
                result['discovered']=dest
                final,code,body,headers=read_page(dest,cache)
                if code!=200:
                    raise PermissionError(f'HTTP {code}')
                data=assess(final,body)
        result.update(data)
        result['page']=urlsplit(final)._replace(query='',fragment='').geturl()
    except PermissionError as e:
        result['status']=str(e)
    except Exception as e:
        result['status']=type(e).__name__
    return result


if __name__=='__main__':
    part=int(sys.argv[1])
    sites = watch_pages() if 'watch' in sys.argv[2:] else list(targets().items())
    batch=sites[part::4]
    with ThreadPoolExecutor(6) as pool,open(f'survey-{part}.jsonl','w') as out:
        for row in pool.map(investigate,batch):
            raw=json.dumps(row)
            print(raw,file=out,flush=True)
            print('SURVEY',base64.b64encode(raw.encode()).decode())
