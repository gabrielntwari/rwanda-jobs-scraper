from discover import read_page, BeautifulSoup, urljoin, re
base='https://careers.mtn.co.rw/'
cache={}
_,code,data,_=read_page(base,cache)
s=BeautifulSoup(data,'html.parser')
print('board',code,s.title,[a['src'] for a in s.select('script[src]')][:6])
for a in s.select('script[src]'):
 u=urljoin(base,a['src'])
 if not u.startswith(base) or 'main.' not in u:continue
 _,code,b,_=read_page(u,cache)
 print('script',code,len(b))
 text=b.decode(errors='replace')
 print('public links',sorted(set(re.findall(r'https://[a-zA-Z0-9.-]*mtn\.co\.rw[/\w.-]*',text)))[:20])
 for m in list(re.finditer(r'(?i)job details|/vacanc|/job[s/]|/career|/published|/openings|joblist|jobposting',text))[:32]:
  print('match',text[m.start()-52:m.end()+66])
