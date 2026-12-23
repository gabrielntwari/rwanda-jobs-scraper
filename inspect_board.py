from collect import parse,records
from discover import read_page,permitted,BeautifulSoup
import concurrent.futures as cf,re
feeds={r['key']:r for r in records('feeds')}
targets={k:feeds[k]['url'] for k in 'oppyouth oppdesk reliefweb rtihs acgroup primeinsurance ahf mpr chaiglobal smartafrica opml bpr skol girleffect rdb rra bnr'.split()}
targets.update(mucuruzi='https://mucuruzi.com/',heineken='https://careers.theheinekencompany.com/search/?q=&locationsearch=Rwanda',dalberg='https://dalberg.hua.hrsmart.com/hr/ats/JobSearch/viewAll',prime2='https://prime.rw/careers/available-positions')
def probe(pair):
 k,url=pair
 try:
  if k in ['dalberg','heineken']:print('CHECK',k,'robots delay',permitted(url));return
  final,status,data,_=read_page(url,{})
  s=BeautifulSoup(data,'html.parser')
  try: result=str(len(parse(dict(feeds[k],url=final),data))) if k in feeds and status==200 else '-'
  except Exception as exc:result=str(exc)[:65]
  summary=' '.join(s.stripped_strings)
  print('CHECK',k,status,len(data),result,summary[:90],re.findall(r'.{0,18}(?:no open|no job|vacancies|no results|opportunities|open positions|no matching).{0,50}',summary,re.I)[:2], [a['href'][:95] for a in s.select('a[href]') if re.search(r'career|jobs?/|recruit|vacanc',a['href'],re.I)][:3])
 except Exception as exc:print('CHECK',k,type(exc).__name__,str(exc)[:130])
with cf.ThreadPoolExecutor(5) as p:list(p.map(probe,targets.items()))
