"""Read public Akazi Kose category cards, admitting only dated Rwanda adverts."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import re
from urllib.parse import urljoin
from bs4 import BeautifulSoup
from quality import DISTRICTS, clean, listing_employer, experience, role

ROOT = 'https://akazikose.com/'
CATEGORIES = ('jobs','tenders','consultancy','internships','public','auction','others')


def compact(text):
    return ''.join(re.findall(r'\w+', clean(text).casefold()))


def employer(text):
    name = listing_employer(text)
    if name=='luxembourgdevelopmentagency':
        return 'luxdev'
    if name=='partnershealthinshutimubuzimapih':
        return 'partnershealth'
    if 'foodhungry' in name:
        return 'foodhungry'
    if 'deutschegesellschaft' in name or name.startswith('gizrwanda'):
        return 'gizrwanda'
    if 'certifiedpublicaccountantsrwanda' in name:
        return 'icpar'
    return name


def title_only(title, company):
    title = role(title,company)
    parts = re.split(r'\s+at\s+',title,flags=re.I)
    if len(parts)>1:
        suffix = compact(parts[-1])
        org = compact(company)
        if min(len(org),len(suffix))>=3 and (suffix.startswith(org) or org.startswith(suffix)):
            title = ' at '.join(parts[:-1])
    return re.sub(r'^(?:an?|the)\s+', '', title, flags=re.I)


def matches(row, known):
    """Compare normalized titles, employer names and deadlines before insertion."""
    title = compact(row['title'])
    org = employer(row['company'])
    for url, other, company, deadline in known:
        if url == row['source_url']:
            return True
        if not company or not other or compact(title_only(other,company)) != title:
            continue
        if deadline and abs((datetime.fromisoformat(row['deadline']).date() -
                             datetime.fromisoformat(str(deadline)[:10]).date()).days)>3:
            continue
        if org == employer(company):
            return True
        if deadline and str(deadline)[:10]==row['deadline']:
            a,b = sorted([compact(company),compact(row['company'])],key=len)
            if len(a)>=6 and b.startswith(a):
                return True
    return False


def parse_page(body, kind, today):
    soup = BeautifulSoup(body,'html.parser')
    cards = soup.select('a[href*="/advert/"]')
    dates, rows = [], []
    for card in cards:
        link = urljoin(ROOT,card['href'])
        if not re.fullmatch(r'https://akazikose\.com/advert/[\w-]+/?',link):
            continue
        fields = {}
        for span in card.select('span'):
            label,_,value = span.get_text(' ',strip=True).partition(':')
            fields[label.strip()] = value.strip()
        try:
            posted = datetime.strptime(fields['Published'],'%d-%m-%Y').date()
            dates.append(posted)
            end = datetime.strptime(fields['Deadline'],'%d-%m-%Y').date()
        except (KeyError,ValueError):
            continue
        location = fields.get('Location','')
        districts = [d for d in ['Kigali',*DISTRICTS] if re.search(r'\b'+d+r'\b', location, re.I)]
        if not (posted<=today<=end and (end-posted).days<=180 and
                (districts or re.search(r'\bRwanda\b',location,re.I)) and card.p and card.h3):
            continue
        company = clean(card.p.get_text(' ',strip=True))
        title = title_only(card.h3.get_text(' ',strip=True),company)
        if not company or not title or compact(title)==compact(company):
            continue
        uid = sha256(link.encode()).hexdigest()[:32]
        rows.append(dict(id=uid,duplicate_hash=uid,source_job_id=uid,source='akazikose',
            source_url=link,title=title[:450],company=company[:240],posted_date=posted.isoformat(),
            deadline=end.isoformat(),location_raw=location[:240],district=districts[0] if len(districts)==1 else '',sector='Tender' if kind=='tenders' else '',
            employment_type={'internships':'Internship','consultancy':'Consultancy'}.get(kind,''),
            experience_years=experience(fields.get('Experience','')),description=''))
    if not dates:
        raise ValueError('No readable Akazi Kose posting dates')
    return rows, max(dates), bool(soup.select_one('a[rel=next]'))


def collect_board(read_page, cache, today=None):
    today = today or datetime.now(timezone(timedelta(hours=2))).date()
    rows = {}
    for kind in CATEGORIES:
        for page in range(1,21):
            url = ROOT+'adverts/'+kind+('' if page==1 else f'?page={page}')
            _,status,body,_ = read_page(url,cache)
            if status!=200:
                raise PermissionError(f'HTTP {status}')
            batch, newest, more = parse_page(body,kind,today)
            for row in batch:
                rows.setdefault(row['source_url'],row)
            if not more or newest < today-timedelta(days=45):
                break
    return list(rows.values())
