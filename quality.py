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
    ('Tender',r"\b(tenders?|(?:gupiganira|gutanga|gutangaza) (?:isoko|amasoko)|(?:itangazo|inyandiko) (?:ry|y)[’']isoko|rfp|rfq|eoi|ifb|invitation (?:to|for) bids?|expression[s]? of interest|request for (proposals?|quotations?|bids?)|supply (and delivery )?of|procurement of|appel d.offres?)\b"),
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
    return (u.hostname.removeprefix('www.'),u.path.rstrip('/'),urlencode(sorted(args)),u.fragment)


def standardize(frame):
    df=frame.copy()
    for col,aliases in [('company',EMP),('education_level',EDU),('sector',SEC)]:
        df[col]=df[col].map(lambda v: aliases.get(key(v),clean(v)))
    df['district']=df.district.map(area)
    df['title']=[role(t,c) for t,c in zip(df.title,df.company)]
    df['category']=[category(t,e,s) for t,e,s in zip(df.title,df.employment_type,df.sector)]
    tenders = df.category.eq('Tender')
    df.loc[tenders, 'education_level'] = ''
    df.loc[tenders, "employment_type"] = ""
    if 'experience_years' in df:
        df.loc[tenders, 'experience_years'] = None
    return df


def consolidate(frame, direct):
    """Collapse high-confidence duplicates in a view. Keep every original in storage."""
    if frame.empty or 'title' not in frame:
        return frame
    grouped={}
    for i,row in enumerate(frame.itertuples()):
        firm=key(row.company)
        role_key=key(row.title)
        deadline=str(row.deadline)[:10] if pd.notna(row.deadline) else ''
        city=key(row.district)
        sig=(firm,role_key,city,deadline,row.category)
        if not (firm and role_key and city and deadline):
            sig=('url',identity(row.source_url) or i,firm,role_key,deadline)
        group=grouped.setdefault(sig,[])
        group.append((row.source in direct, bool(row.is_active) if pd.notna(row.is_active) else False,
                      row.source,i,row.source_url))
    keep=[]
    for rows in grouped.values():
        # Ambiguous same-board requisitions remain separate.
        if len(rows)>1 and len({r[2] for r in rows})!=len(rows):
            keep.extend((r[3],[]) for r in rows)
            continue
        winner=max(rows,key=lambda r:(r[1],r[0],-r[3]))
        keep.append((winner[3],[(r[2],r[4]) for r in rows if r!=winner]))
    keep.sort()
    result=frame.iloc[[i for i,_ in keep]].copy()
    result['also_listed']=[links for _,links in keep]
    return result


def reviewed(frame, employers):
    """Build the public view from newest-first records without editing raw data."""
    df = standardize(frame)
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
    direct = df.source.map(employers)
    known = df.company.eq('') & direct.notna()
    df.loc[known,'company'] = direct[known]
    df = standardize(df)
    for field in ('posted_date','deadline'):
        df[field] = pd.to_datetime(df[field],errors='coerce')
    enrich_details(df)
    conflict = df.deadline.dt.normalize() < df.posted_date.dt.normalize()
    if 'evidence' in df:
        for i in df.index[conflict]:
            stated = stated_deadline(df.at[i,'evidence'])
            if pd.notna(stated) and stated >= df.at[i,'posted_date'].normalize():
                df.at[i,'deadline'] = stated
                conflict.at[i] = False
        df = df.drop(columns='evidence')
    df.loc[conflict,'deadline'] = pd.NaT
    df.loc[conflict,'is_active'] = False
    # Preserve different jobs sharing a board URL and distinct recruitment rounds.
    signature = df[['source','title','company','district','deadline','posted_date']].assign(url=urls)
    repeat = urls.astype(bool) & signature.duplicated()
    return df.loc[~repeat & df.title.ne('')].copy()


def named_employer(text):
    """Only use explicit labels or an employer's own standard introduction."""
    text = clean(text)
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


def stated_deadline(text):
    dates = set()
    for match in re.finditer(
            r'\b(?:application deadline|deadline for applications|closing date|deadline)\s*(?:is\s+)?[:\-]?\s*'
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
    for m in _EXPERIENCE.finditer(text):
        low, high, plus = m.groups()
        if int(low) <= int(high or low) <= 50:
            values.add(low + ('–'+high if high else plus or ''))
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
