from collect import parse,records
from discover import read_page,permitted,BeautifulSoup
import concurrent.futures as cf,re
feeds={r['key']:r for r in records('feeds')}
targets=dict(reliefweb="https://reliefweb.int/jobs?list=Rwanda%20Jobs&advanced-search=%28C198%29",desk="https://opportunitydesk.org/feed/",mucuruzi="https://mucuruzi.com/category/opportunities/",prime="https://www.prime.rw/careers/available-positions")
def probe(pair):
 k,url=pair
 try:
  final,status,data,_=read_page(url,{})
  s=BeautifulSoup(data,'html.parser')
  print('CHECK',k,status,len(data),' '.join(s.stripped_strings)[:80])
  if k=='reliefweb':
   print('CHECK article',len(s.select('article')))
   for a in s.select('article')[:12]:print('CHECK sample',' '.join(a.stripped_strings)[:210],[(x.get('href','')[:105]) for x in a.select('a')][:6])
   print('CHECK locations',[a.get('href') for a in s.select('a[href]') if 'Rwanda' in a.text][:4])
  if k in ("oppdesk","oppyouth"):print('CHECK parsed',len(parse(feeds[k],data)))
 except Exception as exc:print('CHECK',k,type(exc).__name__,str(exc)[:105])
with cf.ThreadPoolExecutor(5) as p:list(p.map(probe,targets.items()))
