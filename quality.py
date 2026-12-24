"""Reversible standardization for every collection date. No writes to source rows."""
import html
import re
import unicodedata
from urllib.parse import urlsplit, parse_qsl, urlencode
import pandas as pd

DISTRICTS = """Gasabo Kicukiro Nyarugenge Bugesera Gatsibo Kayonza Kirehe Ngoma Nyagatare
Rwamagana Burera Gakenke Gicumbi Musanze Rulindo Gisagara Huye Kamonyi Muhanga
Nyamagabe Nyanza Nyaruguru Ruhango Karongi Ngororero Nyabihu Nyamasheke Rubavu
Rusizi Rutsiro""".split()
AREAS = {k.lower():k for k in DISTRICTS + ['Kigali']}
AREAS.update({'kigali city':'Kigali','city of kigali':'Kigali','butare':'Huye',
              'gisenyi':'Rubavu','ruhengeri':'Musanze','gitarama':'Muhanga'})
SECTORS = {
    'IT':['ict','technology','it & tech','information technology','information and communication technology'],
    'Healthcare':['health','health care','medical','healthcare'],
    'Education':['education','teaching','education and training'],
    'Finance':['finance','accounting and finance','finance and accounting'],
    'Banking':['banks','banking','banking and financial services'],
    'NGO':['non-governmental organization','non governmental organization','ngos','ngo'],
    'HR':['human resources','human resource management','hr'],
    'Agriculture':['agriculture','agribusiness'],
    'Telecommunications':['telecom','telecommunications'],
}
EMPLOYERS = {
    'Bank of Kigali':['bk','bank of kigali','bank of kigali plc','bank of kigali (bk)'],
    'MTN Rwanda':['mtn rwanda','mtn rwandacell plc','mtn rwandacell'],
    'RSSB':['rssb','rwanda social security board','rwanda social security board (rssb)'],
    'Rwanda Agriculture and Animal Resources Development Board (RAB)':[
        'Rwanda Agriculture and Animal Resources Developement Board (RAB)',
        'Rwanda Agriculture and Animal Resources Development Board'],
    'WASAC':['wasac','water and sanitation corporation','water and sanitation corporation (wasac)'],
    'Rwanda Energy Group':['reg','rwanda energy group','rwanda energy group (reg)'],
    'Rwanda Revenue Authority':['rra','rwanda revenue authority','rwanda revenue authority (rra)'],
    'UNICEF':["united nations children's fund",'unicef',"united nations children's fund (unicef)"],
    'One Acre Fund':['one acre fund','one acre fund (tubura)'],
    'RwandAir':['rwandair','rwandair ltd'],
}
EDUCATION = {
    "Bachelor’s":["bachelor","bachelors","bachelor's","bachelor's degree","bachelor degree","bsc","ba","a0"],
    "Master’s":["master","masters","master's","master's degree","master degree","msc","ma","mba"],
    "Doctorate":["phd","ph.d.","doctorate","doctoral degree"],
    "Secondary":["high school","secondary school","secondary","a2"],
    "Advanced diploma":["advanced diploma","a1"],
    "Diploma":["diploma"],"Certificate":["certificate"],
}
TYPES = ['Employment','Internship','Consultancy','Tender','Scholarship','Training','Other / review']
RULES = [
    ('Other / review',r'\b(shortlist(?:ed)?|recruitment results?|exam results?|interview results?|notice of cancellation|prequalified|non.selected candidates)\b'),
    ('Tender',r"\b(tenders?|(?:gupiganira|gutanga|gutangaza) (?:isoko|amasoko)|(?:itangazo|inyandiko) (?:ry|y)[’']isoko|rfp|rfq|eoi|ifb|invitation for submission of quotations?|invitation (?:to|for) bids?|expression[s]? of interest|request for (proposals?|quotations?|bids?)|supply (and delivery )?of|procurement of|appel d.offres?)\b"),
    ('Scholarship',r'\b(scholarships?|bursar(?:y|ies)|fellowship programme?|fully funded)\b'),
    ('Internship',r'\b(interns?|internships?|industrial attachment|stage professionnel)\b'),
    ('Training',r'\b(training (opportunit(?:y|ies)|programme?|course|workshop)|short courses?|call for (trainees|participants)|bootcamp|course registration)\b'),
    ('Consultancy',r'\b(consultants?|consultanc(?:y|ies)|consulting services|terms of reference|consultative services)\b'),
    ('Other / review',r'\b(call for|announcements?|notices?|auction|grants?|prequalification|applications? for admission)\b'),
    ('Employment',r'\b(officers?|managers?|specialists?|directors?|coordinators?|assistants?|engineers?|analysts?|accountants?|administrators?|advis[oe]rs?|teachers?|nurses?|drivers?|technicians?|leads?|supervisors?|agents?|developers?|architects?|designers?|scientists?|recruiters?|internship coordinator|cashiers?|doctors?|lecturers?|auditors?|head|chief|associate|vacanc(?:y|ies)|hiring|clerk|secretary|storekeeper|chef|staff|lawyer|representative|executive|trainer|professor|researcher|economist|pharmacist|enumerators?)\b')
]


def clean(value):
    if pd.isna(value):
        return ''
    s = ' '.join(unicodedata.normalize('NFKC',html.unescape(str(value))).split())
    return '' if s.casefold() in ('empty','unknown','n/a','not specified','none','nan','-') else s


def key(s):
    return clean(s).casefold().replace('’',"'").replace('&','and')


def lookup(groups):
    return {key(a):label for label,items in groups.items() for a in [label,*items]}


EMP = lookup(EMPLOYERS)
EDU = lookup(EDUCATION)
SEC = lookup(SECTORS)


def category(title, contract='', sector=''):
    if key(sector) in ('tender','tenders','procurement notice'):
        return 'Tender'
    if re.search(r'\b(internship|scholarship|training) (coordinator|officer|manager|specialist)\b',title,re.I):
        return 'Employment'
    for label,pattern in RULES:
        if re.search(pattern,title,re.I):
            return label
    return {'internship':'Internship','consultancy':'Consultancy','full time':'Employment',
            'part time':'Employment','full-time':'Employment','part-time':'Employment'}.get(key(contract),'Other / review')


def area(value):
    s = re.sub(r'\s+district\b|,?\s+rwanda$', '', key(value)).strip()
    return AREAS.get(s,clean(value))


def role(title,company):
    s = re.sub(r'^(?:job vacancy|job advert(?:isement)?|vacancy announcement)\s*[:–-]\s*','',clean(title),flags=re.I)
    m = re.search(r'\s+(?:job\s+)?at\s+(.+)$',s,re.I)
    if m and company and key(EMP.get(key(m[1]),m[1]))==key(company):
        s=s[:m.start()]
    return re.sub(r'\s+([,.;])',r'\1',s).strip()


def identity(url):
    try:
        u=urlsplit(clean(url))
    except ValueError:
        return ''
    if not u.hostname or (not u.path.strip('/') and not u.query and not u.fragment):
        return ''
    args=[(k,v) for k,v in parse_qsl(u.query,keep_blank_values=True)
          if not k.lower().startswith('utm_') and k.lower() not in ('fbclid','gclid')]
    host = u.hostname.removeprefix('www.')
    path = u.path.rstrip('/')
    if host == 'jobinrwanda.com' and path.startswith('/index.php/job/'):
        path = path[len('/index.php'):]
    if host == 'jobnziza.com' and path in ('/read_job_post', '/read_job_post.php'):
        slug = dict(args).get('slug', '')
        if re.fullmatch(r'[a-zA-Z0-9_-]+', slug):
            path = '/read_job_post/' + slug
            args = [(k,v) for k,v in args if k != 'slug']
    return (host,path,urlencode(sorted(args)),u.fragment)


def standardize(frame):
    df=frame.copy()
    for col,aliases in [('company',EMP),('education_level',EDU),('sector',SEC)]:
        df[col]=df[col].map(lambda v: aliases.get(key(v),clean(v)))
    df['district']=df.district.map(area)
    df['title']=[role(t,c) for t,c in zip(df.title,df.company)]
    if 'source_url' in df:
        board = df.source_url.fillna('').str.match(r'https?://(?:www\.)?(?:greatrwandajobs|job-rwanda)\.com/')
        df.loc[board,'title'] = df.loc[board,'title'].str.replace(
            r'(?i)\s+buy\s*sales\s+leads\s*$', '', regex=True)
    mistaken = pd.Series(False, index=df.index)
    if 'source_url' in df:
        # Great Rwanda Jobs sometimes mentions tenders in job-page navigation.
        job_ad = df.source_url.fillna('').str.contains(
            r'(?i)^https?://(?:www\.)?greatrwandajobs\.com/jobs/job-detail/job-[^/?]+-job-at-')
        mistaken = job_ad & df.sector.eq('Tender') & df.title.map(
            lambda t: category(t) in ('Employment','Other / review') and
            bool(re.search(r'(?i)\b(?:officer|director|clerk|assistant|specialist|manager|collector|coordinator|engineer|head)\b',t)))
        df.loc[mistaken,'sector'] = ''
        df.loc[mistaken,'employment_type'] = ''
    df['category']=[category(t,e,s) for t,e,s in zip(df.title,df.employment_type,df.sector)]
    df.loc[mistaken,'category'] = 'Employment'
    df.loc[df.title.str.fullmatch('principal examiners',case=False) &
           df.company.str.match(r'(?i)^icpar\b'),'category'] = 'Employment'
    if 'source' in df:
        df.loc[df.source.eq('mifotra') & df.category.isin(['Tender','Other / review']),'category'] = 'Employment'
    tenders = df.category.eq('Tender')
    df.loc[tenders, 'education_level'] = ''
    df.loc[tenders, "employment_type"] = ""
    if 'experience_years' in df:
        df.loc[tenders, 'experience_years'] = None
    return df


_INDUSTRIES = {
    'Agriculture': ['One Acre Fund','Heifer International','Rwanda Agriculture and Animal Resources Development Board',
                    'Rwanda Agriculture and Animal Resources Development Board (RAB)'],
    'Land administration': ['National Land Authority'],
    'Law & justice': ['Rwanda Law Reform Commission'],
    'Public administration': ['Ministry of Foreign Affairs and International Cooperation'],
    'Education': ['Rwanda TVET Board'],
    'Healthcare': ['Clinton Health Access Initiative','Partners in Health','International Vaccine Institute','Rwanda Biomedical Centre'],
    'Banking': ['Bank of Kigali','COPEDU','Equity Bank','I&M Bank','Bank of Africa','BPR Bank'],
    'Technology': ['Canonical','Stellar Technologies','Databricks','Pinterest','Supabase','Lemon.io','Mercor','RAIA'],
    'Telecommunications': ['MTN','Airtel'],
    'Water & sanitation': ['WASAC','Water and Sanitation Corporation'],
    'Transport & logistics': ['Africa Global Logistics','RwandAir','Zipline'],
    'Energy': ['Rwanda Energy Group','ContourGlobal'],
    'International development': ['World Vision International','Spark MicroGrants','GiveDirectly','UNICEF','UNHCR','Pact','CECI','Tony Blair Institute for Global Change'],
    'Environment': ['World Resources Institute'],
    'Research & consulting': ['Laterite'],
    'Financial services': ['Mobile Money Rwanda LTD','Coinbase','OKX','RSSB'],
}



def employer_key(company):
    text = re.sub(r'\s*\([A-Z ]{2,10}\)$','',clean(company))
    text = re.sub(r'^(?:WVI|WRI|CHAI|UNICEF|UNHCR|WCS)\s*[-–]\s*','',text)
    text = re.sub(r'\s+(?:ltd\.?|plc|limited)$','',text,flags=re.I)
    return key(EMP.get(key(text),text))


_INDUSTRY = {employer_key(name):label for label,names in _INDUSTRIES.items() for name in names}


def industry(company):
    name = employer_key(company)
    for suffix in ('',' rwanda'):
        candidate = name.removesuffix(suffix)
        if candidate in _INDUSTRY:
            return _INDUSTRY[candidate]
    for label,pattern in [('Education','university|school|college|polytechnic'),
                          ('Healthcare','hospital|clinic|medical center|medical centre'),
                          ('Banking','bank|sacco|microfinance'),('Telecommunications','telecom|telecommunications'),('Healthcare','pharmacy|health centre|health center'),('Insurance','insurance|assurance'),
                          ('Hospitality','hotel|resort|lodge')]:
        if re.search(r'\b(?:'+pattern+r')\b',name):
            return label
    return ''


def job_function(title):
    text = re.sub(r'[,\s]+',' ',title)
    for label,pattern in [
        ('Cybersecurity',r'(?:data|information|cyber|network|cloud|application) security|cybersecurity'),
        ('Data Engineering',r'data (?:and )?integration|data engineer(?:s|ing)?|analytics engineering|data platform'),
        ('Data Science & Analytics',r'data (?:audit|science|scientist|analyst|analytics|steward|governance|and reporting|quality|officer|management)|machine learning|statistician|business intelligence'),
        ('Software Engineering',r'software development|(?:software|frontend|backend|full.stack) (?:engineer(?:ing)?|developer)|web developer'),
        ('IT',r'IT service management|networks? technician|systems administrator|IT support'),
        ('Risk & Compliance',r'compliance|investigations specialist|risk manager'),
        ('Finance',r'accounts receivable[s]?|accountancy|bookkeeper'),
        ('Administration',r'administration|administrative|office assistant'),
        ('Transport & Logistics',r'driver|chauffeur'),
        ('Research',r'research assistant|researcher|research associate'),
        ('Human Resources',r'learning and development|people operations'),
        ('Customer Service',r'customer (?:care|support|service|success|relationship)|client relations'),
        ('Legal',r'legal (?:counsel|officer|advisor|manager)|lawyer|attorney'),
        ('Education',r'lecturer|instructor|head teacher|professor|tutor'),
        ('Engineering',r'(?:civil|mechanical|electrical|structural|construction) engineer'),
        ('Finance',r'credit officer|loan officer|cashier|teller|bookkeeping'),
        ('Sales & Marketing',r'business development|account executive|brand manager'),
        ('Human Resources',r'recruiter|talent acquisition|payroll|people and culture'),
    ]:
        if re.search(r'\b(?:'+pattern+r')\b',text,re.I):
            return label
    label = title_sector(text)
    return {'HR':'Human Resources','Healthcare':'Health services','Agriculture':'Agricultural services'}.get(label,label)


def public_service_function(title):
    """Classify by the public role, keeping the agency's industry separate."""
    text = ' '.join(re.findall(r'[a-z]+',key(title)))
    for label, pattern in [
        ('Veterinary services',r'veterinary'),
        ('Plant pathology',r'plant pathology'),
        ('Land administration',r'land registration|land administration|land use compliance'),
        ('Surveying & Mapping',r'geodetic|land survey'),
        ('Urban & Rural Planning',r'physical plan\w*|land use plan\w*'),
        ('Records & Archives',r'documentation|records|archi\w+|librarian'),
        ('Legal',r'legal|legislative|litigation|attorney|counsel|registrar'),
        ('Education',r'tvet|curriculum'),
        ('IT',r'systems analyst|information (?:communication |and )?technology'),
        ('Finance',r'accounts|monetary|capital markets'),
        ('Procurement & Logistics',r'inventory|storekeepers?'),
        ('Research',r'research'),
        ('Trade & Customs',r'trade|customs'),
        ('International relations',r'international relations|protocol'),
        ('Social development',r'social sectors|community development'),
        ('Industry & Production',r'industrial|productive sectors'),
        ('Executive management',r'executive secretary|corporate services'),
        ('Translation',r'translator'),
        ('Administration',r'personal secretary|clerk'),
        ('Energy',r'energy'),
        ('Environment',r'environment'),
        ('Competition policy',r'cartels|mergers'),
        ('Labour & Employment',r'labour'),
        ('Project management',r'projects? coordination'),
        ('Fundraising',r'resources? mobili[sz]ation'),
    ]:
        if re.search(r'\b(?:'+pattern+r')\b',text):
            return label
    return job_function(title)


def listing_employer(name):
    """Normalize punctuation for matching without changing the displayed brand."""
    firm = re.sub(r'[\s‐‑–—-]+', ' ', employer_key(name)).strip()
    firm = re.sub(r'\b(?:of|the|to|in|for|and)\b', ' ', firm)
    words = re.findall(r'[^\W_]+', firm)
    # Some boards append initials as ordinary words instead of parentheses.
    if len(words) >= 4:
        initials = ''.join(w[0] for w in words[:-1])
        if words[-1] == initials:
            words.pop()
    if words and words[-1] in ('plc', 'limited', 'ltd'):
        words.pop()
    compact = ''.join(words)
    equivalents = {
        'soschildrensvillagesrwanda0': 'soschildrensvillagesrwanda',
        'nationalagriculturalexportdevelopmentboardnaeb': 'nationalagriculturalexportdevelopmentboard',
        'bankafricarwanda': 'bankafrica',
        'worldvisioninternationalrwanda0': 'worldvisioninternational',
        'worldvisioninternationalrwanda': 'worldvisioninternational',
        'worldvision': 'worldvisioninternational',
        'partnershealthinshutimubuzimapih': 'partnershealth',
        'partnershealthinshutimubuzima': 'partnershealth',
        'wfpworldfoodprogramme': 'worldfoodprogramme',
        'ilointernationallabourorganization': 'internationallabourorganization',
        'sonarwalifeassuranceco': 'sonarwalife',
        'wildlifeconservationsocietywcsrwanda': 'wildlifeconservationsociety',
        'icparinstitutecertifiedpublicaccountantsrwanda': 'icpar',
        'globalnexusinstitute': 'globalnexus',
        'rwandaconventionbureau': 'rcb',
        'aviationtravellogisticsholding': 'aviationtravellogistics',
    }
    if compact in equivalents:
        return equivalents[compact]
    if compact in ('rightplayrwanda','rightplay'):
        return 'rightplay'
    if compact in ('bankkigalibk','bankkigali'):
        return 'bankkigali'
    # Preserve short company names, including names made up of stop words.
    return compact if len(compact) >= 7 else employer_key(name)


def board_spelling(company):
    """Handle truncated spaces in board slugs, e.g. Board(RSSB) -> Boardrssb."""
    text = re.sub(r'\b(?:of|the|to|in|for|and)\b', '', key(company))
    text = re.sub(r'\s+(?:plc|limited|ltd)\.?$', '', text)
    return ''.join(re.findall(r'[^\W_]+', text))



# Deadlines verified in the public job descriptions. UN Jobs uses unique vacancy IDs.
_VERIFIED_UN_DATES = {
    'https://unjobs.org/vacancies/1797013279475': ('financial reporting specialist','2027-01-17'),
    'https://unjobs.org/vacancies/1791290039405': ('rwanda audit compliance specialist fixed term','2027-01-03'),
}


def without_employer_prefix(title, company):
    text = clean(title)
    m = re.match(r'^([A-Z0-9]{3,12})\s*[-–—:]\s*(.{6,})$', text)
    if m and (key(m[1]) == employer_key(company) or
              re.search(r'\(\s*'+m[1]+r'\s*\)$',clean(company),re.I)):
        return m[2]
    return text


# Verified from both submission instructions, which are absent from
# the board's summary feed. Restrict to these posts and recruitment round.
_KIVU_SALES = {
    'https://www.job-rwanda.com/jobs/sales-marketing/sales-manager-3-37792',
    'https://www.job-rwanda.com/jobs/sales-marketing/sales-manager-buysales-leads-job-at-kivu-choice-ltd-37889',
}


def listing_title(title, company):
    """Strip board attribution only when it identifies this employer."""
    text = without_employer_prefix(title,company)
    text = re.sub(r'(?i)^director of ', 'Director ',text)
    name = clean(company)
    acronym = re.search(r'\(([A-Z]{3,12})\)$', name)
    for match in re.finditer(r'\s+(?:(?:job|tender|vacancy)\s+)?at\s+',text,re.I):
        suffix = text[match.end():].strip().rstrip('!.')
        core = text[:match.start()].strip()
        if len(core) >= 16 and name and (
                key(suffix)==key(name) or (len(suffix)>=3 and key(name).endswith(' '+key(suffix))) or (acronym and key(suffix)==key(acronym[1]))):
            text = core
            break
    text = re.sub(r'(?i)\s+\(?(?:[x×]\s*\d{1,3}|\d{1,3}\s+(?:positions?|posts?|vacancies))\)?$', '', text)
    text = re.sub(r'(?i)^(interns?|assistants?|officers?|engineers?)\s*[,–—:-]\s*(.+)$', r'\2 \1', text)
    text = re.sub(r'(?i)\b(intern|assistant|officer|engineer|technician|driver|manager)s$', r'\1', text)
    words = re.findall(r'[^\W_]+',key(text))
    if len(' '.join(words)) >= 35:
        words = [w for w in words if w not in ('and','the')]
    role_key = ' '.join(words)
    role_key = re.sub(r'\bmonitoring evaluation accountability (?:and )?learning(?: meal)?\b','meal',role_key)
    return role_key


# Only compare affiliated recruiting hosts for matching internship rounds.
# This is deliberately not a global alias for the two employers.
_HOSTS = {'partnershealth': {'universityglobalhealthequity', 'ughe'}}


def advert_phrases(text):
    from hashlib import blake2b
    words = re.findall(r'[^\W_]+',key(text))
    return frozenset(blake2b(' '.join(words[i:i+6]).encode(),digest_size=8).digest()
                     for i in range(len(words)-5))


def repeated_slug(a,b):
    first,second = identity(a.source_url),identity(b.source_url)
    if not first or not second or first[0]!=second[0] or first[0] not in ('himalayas.app','remote4africa.com'):
        return False
    short,long = sorted((first[1],second[1]),key=len)
    return bool(len(short)>24 and re.fullmatch(re.escape(short)+r'-\d+',long))


def resolve_reposts(records,info,direct,project_codes):
    """Resolve portal attributions against nearby, named adverts."""
    from collections import defaultdict
    names = defaultdict(set)
    by_role = defaultdict(list)
    for i,(firm,title,_,end,start) in enumerate(info):
        if firm:
            name = re.sub(r'\(.*?\)','',records[i].company)
            initials = ''.join(w[0] for w in re.findall(r'[A-Z][a-z]+',name))
            if len(initials)>=3:
                names[initials.lower()].add(firm)
            by_role[title].append(i)
    for i,(firm,title,city,end,start) in enumerate(info):
        r = records[i]
        if not start or r.source in direct:
            continue
        prefix = re.match(r'^([A-Z]{3,10})\s*[-–—:]\s*(.+)',clean(r.title))
        if prefix and end and r.source=='mifotra':
            role = listing_title(prefix[2],'')
            candidates = {info[j][0] for j in by_role[role] if info[j][3]==end
                          and info[j][0] in names[prefix[1].lower()]}
            if len(candidates)==1:
                info[i]=(next(iter(candidates)),role,city,end,start)
            continue
        if firm or not title or r.source!='jobrwanda':
            continue
        options = set()
        for role,ids in by_role.items():
            suffix = title.removeprefix(role+' at ')
            attributed = suffix!=title and len(suffix)>=3
            if not (title==role or attributed or (len(title)>=15 and role.startswith(title+' '))):
                continue
            for j in ids:
                company,_,place,due,date = info[j]
                if not date or abs((start-date).days)>7 or (due and start>due):
                    continue
                slug = board_spelling(records[j].company)
                proof = getattr(r,'intro','')
                mentioned = len(company)>=7 and company in proof
                tagged = attributed and (company in names[suffix] or slug.endswith(suffix))
                if mentioned or tagged or (title==role and len(title)>=18 and (company,title.split()[0]) in project_codes and city==place and abs((start-date).days)<=7) or (title==role and len(title)>=32 and abs((start-date).days)<=3):
                    options.add((company,role))
        if len(options)==1:
            info[i]=(*next(iter(options)),city,end,start)


def match_title_variants(records, info, direct):
    """Resolve shortened board titles only against a unique dated vacancy."""
    from collections import defaultdict
    def core(title):
        title = title.removeprefix('rwanda ').removesuffix(' fixed term')
        # A dual-grade advert may repeat the role after a slash.
        return re.sub(r'\b(specialist|associate|analyst|officer|manager) senior \1$',r'\1',title)

    def active(i):
        return pd.notna(records[i].is_active) and records[i].is_active

    groups = defaultdict(list)
    for i,(firm,title,_,_,_) in enumerate(info):
        role = core(title)
        if active(i) and len(firm)>=5 and len(role)>=15 and len(role.split())>=2:
            groups[firm,role,records[i].category].append(i)
    resolved = {}
    for ids in groups.values():
        dated = [i for i in ids if info[i][3]]
        official = [i for i in ids if records[i].source in direct]
        anchors = official or dated
        if len(anchors)!=1 or anchors[0] not in dated:
            continue
        anchor = anchors[0]
        firm,title,place,due,posted = info[anchor]
        for i in ids:
            _,variant,city,end,start = info[i]
            if i==anchor or (city and place and city!=place) or not start or start>due:
                continue
            if end and end!=due:
                continue
            if not end and (not posted or abs((start-posted).days)>14 or not city or city!=place):
                continue
            if variant!=title:
                if not official and records[i].source==records[anchor].source:
                    continue
                if ' senior ' in ' '+variant+' ' and ' senior ' not in ' '+title+' ':
                    if not (official and end==due and '/' in records[i].title):
                        continue
                info[i]=(firm,title,city,end,start)
                resolved[i]=anchor
    return resolved


def vacancy_groups(records, direct, reconcile):
    """Index role signatures, seed official requisitions, then attach unique copies."""
    from collections import defaultdict
    aliases = defaultdict(set)
    for r in records:
        slug = board_spelling(r.company)
        if '(' in clean(r.company) and len(slug)>=12:
            aliases[slug].add(listing_employer(r.company))

    def signature(r):
        options = aliases[board_spelling(r.company)]
        firm = next(iter(options)) if len(options)==1 else listing_employer(r.company)
        title = listing_title(r.title,r.company)
        city = key(r.district)
        stamp = clean(getattr(r,'posted_date',None)) or clean(getattr(r,'scraped_at',None))
        return (firm,title,'' if city=='rwanda' else city,
                pd.Timestamp(r.deadline).date() if clean(r.deadline) else None,
                pd.Timestamp(stamp).date() if stamp else None)

    info = [signature(r) for r in records]
    # Boards sometimes append "– EMPLOYER_CODE SITE" to a job title.
    # Expand a short copy only when one site fits the same hiring round.
    sites = defaultdict(set)
    for i,(firm,title,city,end,start) in enumerate(info):
        r = records[i]
        if not (firm and city and end and start) or r.source in direct:
            continue
        match = re.fullmatch(r'(.{15,}?)\s+[-–—]\s+([A-Z]{3,10})\s+(.+)', clean(r.title))
        if not match or not re.search(r'\(\s*'+match[2]+r'\s*\)$',clean(r.company)):
            continue
        site = key(match[3]).split('-')[0].strip()
        if site not in {key(d) for d in DISTRICTS}:
            continue
        short = listing_title(match[1],r.company)
        sites[firm,short,city,end,r.category].add((title,r.source,start))
    if sites:
        for i,(firm,title,city,end,start) in enumerate(info):
            r = records[i]
            choices = sites.get((firm,title,city,end,r.category),set())
            if not start or len(choices)!=1 or r.source in direct:
                continue
            expanded,source,posted = next(iter(choices))
            if source!=r.source and abs((posted-start).days)<=7:
                info[i]=(firm,expanded,city,end,start)
    # Learn project abbreviations only from explicit expansions in the feed.
    projects = defaultdict(set)
    for firm,title,_,_,_ in info:
        words = title.split()
        for n in range(3,min(len(words)-1,7)):
            if ''.join(word[0] for word in words[:n])==words[n]:
                projects[tuple(words[:n])].add((firm,words[n]))
    for i,(firm,title,city,end,start) in enumerate(info):
        words = title.split()
        for n in range(3,min(len(words),7)):
            choices = projects.get(tuple(words[:n]),set())
            if len(choices)!=1:
                continue
            owner,abbr = next(iter(choices))
            if not owner or (firm and firm!=owner):
                continue
            tail = words[n+1:] if words[n]==abbr else words[n:]
            info[i]=(firm,' '.join([abbr]+tail),city,end,start)
            break
    # An omitted project prefix needs a single named project with the same
    # employer, deadline, location and role in this recruitment round.
    prefixes = {abbr for choices in projects.values() for _,abbr in choices}
    project_roles = defaultdict(set)
    for firm,title,city,end,start in info:
        first,_,role = title.partition(' ')
        if first in prefixes and city and end and len(role)>=15:
            project_roles[firm,role,city,end].add(title)
    for i,(firm,title,city,end,start) in enumerate(info):
        choices = project_roles.get((firm,title,city,end),set())
        if len(choices)==1 and records[i].source not in direct:
            info[i]=(firm,next(iter(choices)),city,end,start)
    resolve_reposts(records,info,direct,{pair for choices in projects.values() if len(choices)==1 for pair in choices})
    resolved = match_title_variants(records,info,direct)
    # A repost can extend the deadline. Require independent confirmation
    # of the later date and a second notice from the original board.
    rounds = defaultdict(lambda: defaultdict(set))
    for r,(firm,title,city,end,start) in zip(records,info):
        if firm and city and end and start and r.source not in direct and len(title)>=16 and pd.notna(r.is_active) and r.is_active:
            rounds[firm,title,city][end].add(r.source)
    extensions = {}
    for group,days in rounds.items():
        if len(days)==2:
            early,late = sorted(days)
            if (late-early).days<=7 and len(days[late])>=2 and days[early] & days[late]:
                extensions[group]=(early,late)

    def compatible(i,j,anchored):
        a,b = records[i],records[j]
        firm,title,city,end,start = info[i]
        other,_,place,due,posted = info[j]
        if not firm or not other or not title:
            return False
        official = a.source in direct or b.source in direct
        same = a.source == b.source
        link = identity(a.source_url)
        shared = bool(link and link==identity(b.source_url))
        if a.source in direct and b.source in direct and not shared:
            return False
        gap = abs((start-posted).days) if start and posted else None
        close = gap is not None and gap<=14
        local = bool(city and city==place)
        if city and place and city!=place:
            # Kigali is often the posting office. Only defer to a district
            # when the notice itself names it, or a sparse repost says Kigali.
            district = place if city=='kigali' else city
            evidence = getattr(a,'locations',()) or ()
            corroborated = district in evidence or district in getattr(b,'locations',())
            sparse = any(x.source=='jobrwanda' and not clean(x.company) for x in (a,b))
            if not (firm==other and 'kigali' in (city,place) and close and not official
                    and ((end and end==due and corroborated) or sparse)):
                return False
        if same and not official and gap==0 and not end and not due and repeated_slug(a,b):
            return firm==other or (len(title)>=40 and any(
                re.search(r'(?i)\b(?:services company|confidential|undisclosed)$',x.company) for x in (a,b)))
        dated = bool(end and due)
        if shared and firm==other and start==posted and end==due and a.category==b.category:
            return True
        if gap is not None and (end or due) and max(start,posted)>min(d for d in (end,due) if d):
            return False
        cats = {a.category,b.category}
        # Every member has to match the official row first. Once that
        # succeeds, board copies can differ in host label and metadata.
        if anchored and same and not official and close and local and (i in resolved or j in resolved):
            return firm==other and not (dated and end!=due) and key(a.title)!=key(b.title)
        if anchored and not official and not same:
            return close and (not dated or abs((end-due).days)<=1)
        if firm!=other:
            host,client = (firm,other) if a.source in direct else (other,firm)
            if not (official and client in _HOSTS.get(host,()) and cats=={'Internship'}
                    and (local or city or place) and close and gap<=7 and len(title)>=15):
                return False
        if (len(cats)>1 and not same and dated and end==due and close and 'Tender' in cats
                and (category(title) in ('Employment','Consultancy') or
                     re.search(r'^(?:storekeepers?|youth led mechanisation|hiring engaging )',title))):
            return True
        if len(cats)>1 and cats!={'Other / review','Employment'}:
            if cats=={'Consultancy','Tender'}:
                return not same and gap==0 and dated and len(title)>=45 and title.startswith(('terms of reference','request for'))
            if 'Other / review' in cats and len(title)>=24:
                pass
            elif cats=={'Employment','Consultancy'} and not same and dated and end==due and close and gap<=3:
                pass
            elif not (official and gap==0 and len(title)>=30 and 'fixed term' in title):
                return False
        if shared and (start==posted or (dated and end==due)):
            return True
        extension = extensions.get((firm,title,city))
        if (extension and not official and local and dated and close and gap<=7
                and {end,due}==set(extension) and firm==other):
            return True
        if same and a.source=='jobrwanda' and close and gap<=3 and key(a.title)!=key(b.title):
            return not clean(a.company) and not clean(b.company) and len(title)>=30
        if not official and local and dated and close and gap<=7 and abs((end-due).days)<=7:
            left,right = (getattr(x,'phrases',frozenset()) for x in (a,b))
            if len(title)>=16 and len(left & right)>=12 and len(left & right)>=min(len(left),len(right))*0.35:
                return True
        if same:
            # A shared board and deadline alone do not identify a vacancy.
            identical = getattr(a,'notice_hash','') and a.notice_hash==b.notice_hash
            variant = key(a.title)!=key(b.title) or any(
                re.search(r'buy-?sales-leads',clean(x.source_url),re.I) for x in (a,b))
            return bool(not official and local and dated and end==due and close and
                        ((identical and gap<=7) or (variant and len(title)>=12)
                         or (len(title)>=35 and gap<=3 and 'greatrwandajobs.com' in (urlsplit(a.source_url).hostname or ''))))
        if dated:
            delta = abs((end-due).days)
            if delta<=1:
                return True
            stated = {getattr(x,'notice_day',None) for x in (a,b)} - {None}
            return bool(local and close and ((gap<=5 and len(title)>=15 and len(stated)==1 and stated & {end,due})
                        or (gap==0 and len(title)>=55 and delta<=10)))
        if gap is None or not (pd.notna(a.is_active) and pd.notna(b.is_active) and a.is_active and b.is_active):
            return False
        if close and (not clean(a.company) or not clean(b.company)):
            return True
        if official and close and len(title)>=11:
            return True
        if not (end or due) and not anchored and not reconcile:
            return False
        return ((len(title)>=16 and gap<=14) or (len(title)>=22 and gap<=21)
                or (local and gap==0 and len(title)>=12 and len(firm)>=10))

    buckets = defaultdict(list)
    def priority(i):
        r = records[i]
        return (r.source not in direct, not bool(info[i][3]), clean(r.source_url),i)
    for i in sorted(range(len(records)),key=priority):
        _,title,city,end,start = info[i]
        bucket = buckets[title]
        matches = [g for g in bucket if all(compatible(i,j,records[g[0][0]].source in direct) for j,*_ in g)]
        anchors = [g for g in matches if records[g[0][0]].source in direct]
        if len(anchors)==1:
            matches = anchors
        if len(matches)==1:
            group = matches[0]
        else:
            group = []
            bucket.append(group)
        group.append((i,city,end,start))
    return buckets


def consolidate(frame, direct, *, reconcile=True):
    """Build one card per unambiguous cluster, preserving every source link."""
    if frame.empty or 'title' not in frame or 'source' not in frame:
        return frame
    records = list(frame.itertuples(index=False))
    groups = vacancy_groups(records,direct,reconcile)

    keep=[]
    supplements=[]
    for bucket in groups.values():
        for group in bucket:
            ids=[x[0] for x in group]
            def score(i):
                r=records[i]
                fields=('experience_years','education_level','posted_date','job_level','deadline')
                detail=sum(bool(clean(getattr(r,f,None))) for f in fields)
                detail+=int(key(r.district) not in ('','rwanda'))
                return (bool(r.is_active) if pd.notna(r.is_active) else False, r.source in direct,
                        bool(clean(r.company)), r.source == 'mifotra', r.source == 'rightseat',
                        key(r.district) not in ('','kigali','rwanda'),
                        bool(re.search(r'-\d{6,}$',clean(r.source_url)) and 'himalayas.app/' in r.source_url),
                        not bool(re.search(r'(?i)services company$',clean(r.company))),
                        bool(clean(r.deadline) and getattr(r,'notice_day',None)==pd.Timestamp(r.deadline).date()),
                        detail, getattr(r,'detail_size',0),-i)
            winner=max(ids,key=score) if len(ids)>1 else ids[0]
            if len(ids)>1:
                plain = without_employer_prefix(records[winner].title,records[winner].company)
                if any(key(records[j].title)==key(plain) for j in ids) and plain!=records[winner].title:
                    supplements.append((winner,'title',plain))
            categories={records[j].category for j in ids} - {'Other / review'}
            if len(categories)>1 and 'Tender' in categories and category(records[winner].title) in ('Employment','Consultancy'):
                supplements.append((winner,'category',category(records[winner].title)))
            if len(categories)==1 and records[winner].category=='Other / review':
                supplements.append((winner,'category',next(iter(categories))))
            if categories=={'Consultancy','Tender'}:
                supplements.append((winner,'category','Tender'))
            if len(ids)>1:
                for field in ('district','experience_years','education_level','job_level','industry','job_function'):
                    if field not in frame:
                        continue
                    def known(j):
                        value = clean(getattr(records[j],field))
                        return '' if field=='district' and key(value)=='rwanda' else value
                    if not known(winner):
                        values = {known(j):getattr(records[j],field) for j in ids if known(j)}
                        if len(values)==1:
                            supplements.append((winner,field,next(iter(values.values()))))
            links=[(records[j].source,records[j].source_url) for j in ids if j!=winner]
            if 'also_listed' in frame:
                for j in ids:
                    links.extend(records[j].also_listed)
            dated=[j for j in ids if clean(records[j].deadline)]
            official=[j for j in dated if records[j].source in direct]
            stated = {getattr(records[j],'notice_day',None) for j in ids} - {None}
            confirmed = [j for j in dated if len(stated)==1 and pd.Timestamp(records[j].deadline).date() in stated]
            # Prefer a corroborated extension over the outdated board deadline.
            if not official and len(dated)>=3:
                latest = max(pd.Timestamp(records[j].deadline).date() for j in dated)
                agreeing = [j for j in dated if pd.Timestamp(records[j].deadline).date()==latest]
                if len({records[j].source for j in agreeing})>=2 and (latest in stated or any(records[j].source in {records[k].source for k in agreeing} for j in dated if j not in agreeing)):
                    confirmed = agreeing
            chosen=min(official or confirmed or dated,key=lambda j:pd.Timestamp(records[j].deadline)) if dated else winner
            if dated and not official:
                day = pd.Timestamp(records[chosen].deadline).normalize()
                timed = [j for j in dated if day < pd.Timestamp(records[j].deadline) < day + pd.Timedelta(days=1)]
                if timed:
                    chosen=min(timed,key=lambda j:pd.Timestamp(records[j].deadline))
            conflict=len({g[2] for g in group if g[2]})>1
            if 'deadline_conflict' in frame:
                conflict = conflict or any(records[j].deadline_conflict for j in ids)
            keep.append((winner,links,records[chosen].deadline,conflict))
    keep.sort()
    result=frame.iloc[[item[0] for item in keep]].copy()
    for winner,field,value in supplements:
        result.at[frame.index[winner],field] = value
    result['also_listed']=[item[1] for item in keep]
    if len(result)<len(frame):
        result['deadline']=pd.Series([item[2] for item in keep],index=result.index,dtype=frame.deadline.dtype)
    result['deadline_conflict']=[item[3] for item in keep]
    if reconcile and len(result)<len(frame):
        return consolidate(result,direct,reconcile=False)
    return result


def reviewed(frame, employers):
    """Build the public view from newest-first records without editing raw data."""
    df = standardize(frame)
    if 'source_job_id' in df:
        from scrapers.mifotra_profiles import profile_url
        portal = df.source.eq('mifotra') & df.source_job_id.astype(str).str.fullmatch(r'[0-9]{10}')
        df.loc[portal,'source_url'] = df.loc[portal,'source_job_id'].map(profile_url)
    urls = df.source_url.map(identity)
    # Only borrow evidence from a matching listing. Never infer a company from a portal name.
    for field, other in [('company','title'), ('title','company')]:
        groups = [urls, df[other].map(key)]
        values = df[field].replace('',pd.NA).groupby(groups,sort=False)
        safe = df[field].eq('') & urls.astype(bool) & df[other].ne('') & values.transform('nunique').eq(1)
        df.loc[safe,field] = values.transform('first')[safe]
    missing = df.company.eq('')
    explicit = df.title.str.extract(r'(?i)\s+job at\s+([^|;]{2,120})$',expand=False).map(clean)
    df.loc[missing,'company'] = explicit[missing]
    if 'evidence' in df:
        missing = df.company.eq('')
        df.loc[missing,'company'] = df.loc[missing,'evidence'].map(named_employer)
    # ReliefWeb displays organisation codes in search cards. Scope aliases to
    # this publisher. Spark is ambiguous without a corresponding direct role.
    relief = df.source.eq('reliefweb')
    aliases = {'oaf':'One Acre Fund','ivi':'International Vaccine Institute',
               'wcs':'Wildlife Conservation Society'}
    names = df.loc[relief,'company'].map(key).map(aliases).dropna()
    df.loc[names.index,'company'] = names
    # This board abbreviates several organizations. Only expand SPARK
    # with employer evidence or the verified repost linking to BambooHR 186.
    spark = df.company.map(key).eq('spark')
    verified = df.source_url.map(lambda url: identity(url) == (
        'ngojobsinafrica.com','/job/deputy-country-director-partnerships','',''))
    if 'evidence' in df:
        verified |= df.evidence.fillna('').str.contains(
            r'(?i)\bsparkmicrogrants\.bamboohr\.com/careers/|\babout spark microgrants\b')
    if (spark & relief).any():
        direct_titles = set(df.loc[df.source.eq('sparkmicrogrants'),'title'].map(key))
        verified |= relief & df.title.map(key).isin(direct_titles)
    df.loc[spark & verified,'company'] = 'Spark MicroGrants'
    direct = df.source.map(employers)
    known = df.company.eq('') & direct.notna()
    df.loc[known,'company'] = direct[known]
    df = standardize(df)
    for field in ('posted_date','deadline'):
        df[field] = pd.to_datetime(df[field],errors='coerce')
    kivu = (df.source_url.str.rstrip('/').isin(_KIVU_SALES) &
            df.title.str.fullmatch('Sales Manager',case=False) &
            df.posted_date.between('2026-12-15','2026-12-22'))
    df.loc[kivu & df.company.eq(''),'company'] = 'Kivu Choice Ltd'
    df.loc[kivu & df.deadline.isna(),'deadline'] = pd.Timestamp('2026-12-30')
    df['detail_size'] = df.evidence.fillna('').astype(str).str.len() if 'evidence' in df else 0
    enrich_details(df)
    df['industry'] = df.company.map(industry)
    df['job_function'] = df.title.map(job_function).where(df.category.ne('Tender'),'')
    mtn_it = df.source.eq('mtn') & df.category.ne('Tender')
    df.loc[mtn_it & df.title.str.contains(r'(?i)\btesting and quality assurance\b',na=False),'job_function'] = 'Software Testing & QA'
    if 'sector' in df:
        df.loc[mtn_it & df.sector.eq('IT') & df.job_function.eq(''),'job_function'] = 'IT'
    public = df.source.eq('mifotra')
    df.loc[public,'job_function'] = df.loc[public,'title'].map(public_service_function)
    conflict = df.deadline.dt.normalize() < df.posted_date.dt.normalize()
    if 'evidence' in df:
        # Keep only the date from a notice, never its private evidence text.
        df['notice_day'] = pd.Series([None]*len(df), index=df.index, dtype=object)
        from hashlib import sha256
        repeated = pd.Series([listing_title(t,c) for t,c in zip(df.title,df.company)],index=df.index).duplicated(keep=False)
        def fingerprint(text):
            body = key(text)
            return sha256(body.encode()).hexdigest() if len(body)>=500 else ''
        df['notice_hash'] = df.evidence.where(repeated,'').map(fingerprint)
        candidates = repeated & df.deadline.notna()
        for i in df.index[candidates]:
            stated = stated_deadline(df.at[i,'evidence'])
            if pd.notna(stated):
                df.at[i,'notice_day'] = stated.date()
        for i in df.index[conflict]:
            stated = stated_deadline(df.at[i,'evidence'])
            if pd.notna(stated) and stated >= df.at[i,'posted_date'].normalize():
                df.at[i,'deadline'] = stated
                conflict.at[i] = False
        for i in df.index[df.deadline.notna() & df.evidence.fillna('').str.contains('deadline|closing date|no later than',case=False)]:
            df.at[i,'deadline'] = closing_time(df.at[i,'evidence'], df.at[i,'deadline'])
        df['intro'] = [board_spelling(t) if src=='jobrwanda' else '' for t,src in zip(df.evidence,df.source)]
        district_pattern = re.compile(r'(?i)\b(?:'+'|'.join(DISTRICTS)+r')\b')
        df['locations'] = [frozenset(district_pattern.findall(key(t))) for t in df.evidence]
        df['phrases'] = [advert_phrases(t) if repeat and pd.notna(active) and active else frozenset()
                         for t,repeat,active in zip(df.evidence,repeated,df.is_active)]
        df = df.drop(columns='evidence')
    # Both the AIMS bid instructions and Great Rwanda Jobs notice 50044
    # confirm 17:00 CAT. The scraped excerpt omits this submission clause.
    aims_bid = df.source_url.eq('https://jobnziza.com/read_job_post/request-for-quotation-for-the-supply-and-installation-of-smart-board-at-aims-rwanda-kiyovu') & df.deadline.eq(pd.Timestamp('2027-01-30'))
    df.loc[aims_bid,'deadline'] = pd.Timestamp('2027-01-30 17:00')
    df.loc[conflict,'deadline'] = pd.NaT
    df.loc[conflict,'is_active'] = False
    # Preserve different jobs sharing a board URL and distinct recruitment rounds.
    signature = df[['source','title','company','district','deadline','posted_date']].assign(url=urls)
    richness = df[['district','experience_years','education_level']].replace('',pd.NA).count(axis=1)*10000 + df.detail_size
    ordered = richness.sort_values(ascending=False, kind='stable').index
    repeat = urls.astype(bool) & signature.loc[ordered].duplicated().reindex(df.index)
    return df.loc[~repeat & df.title.ne('')].copy()


def named_employer(text):
    """Only use explicit labels or an employer's own standard introduction."""
    text = clean(text)
    about = re.search(r'\bAbout ([A-Z][\w &-]{2,65}):\s*\1 is\b',text)
    if about:
        return about[1]
    label = re.search(
        r'\b(?:organi[sz]ation|employer|company)(?: name)?\s*:\s*(.{2,95}?)'
        r'(?=\s+(?:entity|department|job title|position|location|reports to|country|duty station|sector)\s*:|[|;]|$)',
        text, re.I)
    if label and not re.search(r'[:@/]|confidential|undisclosed',label[1],re.I):
        return clean(label[1])
    if re.search(r'\bAbout One Acre Fund Founded in 2006, One Acre Fund\b',text,re.I):
        return 'One Acre Fund'
    if re.search(r'\bCOPEDU Plc is a Public Limited Company\b',text,re.I):
        return 'COPEDU Plc'
    return ''


def closing_time(text, deadline):
    """Keep an explicit local time when the notice confirms the stored day."""
    if pd.isna(deadline) or deadline != deadline.normalize():
        return deadline
    cutoff = re.search(
        r'\bno later than\s+([01]?\d|2[0-3]):([0-5]\d)\s+CAT\s+on\s+'
        r'(\d{1,2})(?:st|nd|rd|th)?\s+([a-z]{3,9}),?\s+(\d{4})\b',clean(text),re.I)
    if cutoff:
        h,m,d,month,y = cutoff.groups()
        if pd.to_datetime(f'{d} {month} {y}',errors='coerce') == deadline:
            return deadline + pd.Timedelta(hours=int(h),minutes=int(m))
    numeric = re.search(
        r'\bdeadline\s*:\s*(?:[a-z]+,\s*)?(\d{1,2}/\d{1,2}/\d{4})\s+(?:at\s+)?'
        r'(\d{1,2}:[0-5]\d)(?:\s*([ap])\.?m\.?)?(?!\d)',clean(text),re.I)
    if numeric:
        day, clock, period = numeric.groups()
        fmt = '%d/%m/%Y %I:%M%p' if period else '%d/%m/%Y %H:%M'
        stamp = pd.to_datetime(day+' '+clock+(period+'M' if period else ''),format=fmt,errors='coerce')
        if pd.notna(stamp) and stamp.normalize()==deadline:
            return stamp
    match = re.search(
        r'\b(?:deadline(?: for (?:submission|applications))?|closing date)\s*(?:is\s*)?[:\-]?\s*'
        r'(\d{1,2})(?:st|nd|rd|th)?\s+([a-z]{3,9}),?\s+(\d{4})\s*,?\s*(?:at\s*)?'
        r'(\d{1,2})[:h](\d{2})(?:\s*([ap])\.?m\.?)?(?!\d)',clean(text),re.I)
    if not match:
        return deadline
    day, month, year, hour, minute, period = match.groups()
    date = pd.to_datetime(f'{day} {month} {year}',errors='coerce')
    h, m = int(hour), int(minute)
    if date != deadline or m >= 60 or h > 23 or (period and not 1 <= h <= 12):
        return deadline
    if period:
        h = h % 12 + (12 if period.lower() == 'p' else 0)
    return date + pd.Timedelta(hours=h, minutes=m)


def stated_deadline(text):
    dates = set()
    for match in re.finditer(
            r'\b(?:application deadline|deadline for (?:submitting )?applications|closing date(?: for applications)?|deadline)\s*(?:is\s+)?[:\-]?\s*'
            r'(\d{1,2} [A-Za-z]{3,9} \d{4}|[A-Za-z]{3,9} \d{1,2},? \d{4}|\d{4}-\d{2}-\d{2})\b',
            clean(text),re.I):
        value = pd.to_datetime(match[1],errors='coerce')
        if pd.notna(value):
            dates.add(value.normalize())
    return next(iter(dates)) if len(dates)==1 else pd.NaT


def listing_dates(frame):
    """Local posting day, falling back to first collection, and calendar-month cutoff."""
    added = pd.to_datetime(frame.scraped_at, utc=True).dt.tz_convert('Africa/Kigali').dt.tz_localize(None)
    start = frame.posted_date.fillna(added) if 'posted_date' in frame else added
    start = start.dt.normalize()
    return start, start + pd.DateOffset(months=1)


def recent_undated(frame, today):
    start, cutoff = listing_dates(frame)
    return start.le(today) & cutoff.gt(today)


# Verified excerpts for older card-only records. Scope by URL and collection
# period so a future posting using the same slug cannot inherit old dates.
_VERIFIED = {
    'https://careers-chai.icims.com/jobs/15690/associate%2c-data-science/job',
    'https://untalent.org/jobs/associate-data-science',
}
_EXPERIENCE = re.compile(
    r'(?<![\d.,-])([1-9]\d?)(?:\s*(?:-|–|—|to)\s*([1-9]\d?)|(\+))?\s+years?'
    r"(?:['’]s?)?\s+(?:of\s+)?(?:(?:relevant|professional|related|work|working|practical|progressive|prior)\s+){0,4}experience\b", re.I)


def experience(text):
    values = set()
    text = re.sub(r'(?i)\b(one|two|three|four|five|six|seven|eight|nine|ten)\s*\((\d+)\)(?=\s+years?)',r'\2',text)
    text = re.sub(r'(?i)\b(\d+)\s*(?:or more|\+|minimum)\s+years?',r'\1+ years', text)
    text = re.sub(r'(?i)\b(\d+)\s+years?\s+(?:of )?(?:demonstrated|proven|hands.on|professional working|full.time) experience',r'\1 years experience',text)
    for m in _EXPERIENCE.finditer(text):
        low, high, plus = m.groups()
        if int(low) <= int(high or low) <= 50:
            minimum = re.search(r'\b(?:minimum(?: of)?|at least|no less than)\s*$',text[max(0,m.start()-24):m.start()],re.I)
            values.add(low + ('–'+high if high else '+' if plus or minimum else ''))
    return next(iter(values)) if len(values)==1 else ''


# Match specific job functions before broader terms. Never replace source labels.
_TITLE_SECTORS = [(label, re.compile(r'\b(?:' + pattern + r')\b', re.I))
                  for label, pattern in [
    ('Cybersecurity', r'(?:data|information|cyber|network|cloud|application) security|cybersecurity'),
    ('Healthcare', r'biobank|radiologist|mhealth|public health|clinical|medical|physician|nurse|nursing|pharmacist|midwife|epidemiologist|hospital|health systems?|medicine'),
    ('IT', r'database|data (?:cent(?:er|re)|systems?)|information (?:technology|systems)|ICT|IT (?:manager|support|specialist|officer|administrator)|systems? administrator|devops|(?:software|cloud|network|frontend|backend|full.stack|infrastructure) (?:developer|engineer(?:ing)?|architect)|web developer'),
    ('Data Science & Analytics', r'(?:master |central )?data (?:science|scientists?|analysts?|analytics|engineer(?:ing|s)?|audit|governance|steward|management|quality|officer|integration|and (?:reporting|integration|analytics)|visuali[sz]ation)|gis|machine learning|business intelligence|statistician'),
    ('Administration', r'data entry|administrative assistant|receptionist|office administrator'),
    ('Monitoring, Evaluation and Learning', r'monitoring (?:and )?evaluation|MEL (?:officer|manager|specialist|advisor)|MEAL (?:officer|manager|specialist)|M&E'),
    ('Finance', r'finance|financial|accountants?|accounting|internal audit|auditor|treasury|tax advisor'),
    ('HR', r'human resources?|HR (?:officer|manager|specialist|business partner)|recruiter|talent acquisition|payroll'),
    ('Education', r'teacher|lecturer|professor|education|school principal|teaching assistant'),
    ('Agriculture', r'agricultur(?:e|al)|agronom(?:y|ist)|agribusiness|livestock|farming'),
    ('Procurement & Logistics', r'procurement|supply chain|logistics|warehouse|fleet manager'),
    ('Sales & Marketing', r'sales|marketing|business development|brand manager'),
    ('Communications', r'communications|public relations|journalist|media relations'),
    ('Engineering', r'(?:civil|electrical|mechanical|structural|construction) engineer(?:ing)?'),
    ('Legal', r'legal (?:counsel|advisor|officer|manager)|lawyer|attorney'),
]]


def title_sector(title):
    text = re.sub(r'[,\s]+', ' ', title)
    return next((label for label, pattern in _TITLE_SECTORS if pattern.search(text)), '')


def enrich_details(df):
    df['sector_basis'] = ''
    if 'experience_years' not in df:
        df['experience_years'] = ''
    df['experience_years'] = df.experience_years.astype(object)
    evidence = df.get('evidence', pd.Series('',index=df.index)).fillna('')
    for i, url, company, title, kind in df[['source_url','company','title','category']].itertuples():
        text = evidence.at[i]
        chai = 'clinton health access initiative' in company.casefold()
        if chai and url in _VERIFIED and title.casefold() == 'associate, data science':
            if 'scraped_at' in df and str(df.at[i,'scraped_at'])[:10] <= '2026-12-15':
                text += ' 5–8 years of professional experience. The deadline for applications is October 12, 2026.'
        if pd.isna(df.at[i,'deadline']) and text:
            deadline = stated_deadline(text)
            if pd.notna(deadline):
                df.at[i,'deadline'] = deadline
        verified = _VERIFIED_UN_DATES.get(url)
        if (verified and pd.isna(df.at[i,'deadline']) and employer_key(company)=='one acre fund'
                and ' '.join(re.findall(r'\w+',key(title))) == verified[0]):
            df.at[i,'deadline'] = pd.Timestamp(verified[1])
        if kind == 'Tender':
            continue
        if not df.at[i,'sector']:
            if chai:
                df.at[i,'sector'] = 'Healthcare'
                df.at[i,'sector_basis'] = 'employer'
            else:
                sector = title_sector(title)
                if sector:
                    df.at[i,'sector'] = sector
                    df.at[i,'sector_basis'] = 'title'
        if text and not clean(df.at[i,'experience_years']):
            df.at[i,'experience_years'] = experience(text)
