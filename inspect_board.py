from collect import parse,records
from discover import read_page,permitted,BeautifulSoup
import concurrent.futures as cf,re
feeds={r['key']:r for r in records('feeds')}
targets={k:feeds[k]['url'] for k in ['reliefweb','oppdesk']}
targets.update(girl='https://jobs.deel.com/5f4232ed-1256-4aed-be48-898f55ea5c21',ahf='https://myjobs.adp.com/ahfexternalcareers/cx',skol='https://www.skolbrewery.rw/careers',prime='https://prime.rw/careers/available-positions',bnr='https://www.bnr.rw/',rdb='https://www.rdb.rw/',mucuruzi='https://mucuruzi.com/feed/')
def probe(pair):
 k,url=pair
 try:
  final,status,data,_=read_page(url,{})
  s=BeautifulSoup(data,'html.parser')
  print('CHECK',k,status,len(data),' '.join(s.stripped_strings)[:80])
  if k=='reliefweb':
   print('CHECK article',len(s.select('article')))
   for a in s.select('article')[:3]:print('CHECK sample',' '.join(a.stripped_strings)[:210],[(x.get('href','')[:70]) for x in a.select('a')][:6])
   print('CHECK locations',[a.get('href') for a in s.select('a[href]') if 'Rwanda' in a.text][:4])
  if k=='oppdesk':print('CHECK parsed',len(parse(feeds[k],data)))
 except Exception as exc:print('CHECK',k,type(exc).__name__,str(exc)[:105])
with cf.ThreadPoolExecutor(5) as p:list(p.map(probe,targets.items()))
