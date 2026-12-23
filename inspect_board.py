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
 for num in ('826',):
  h=re.search(r'\b'+num+r':"([a-f0-9]{8})"',text)[1]
  _,status,js,_=read_page(base+f'static/js/{num}.{h}.chunk.js',cache)
  print('public page',num,status,len(js))
  j=js.decode(errors='replace')
  for m in list(re.finditer('(?i)fetch\\(|/api/|job details|/jobs/|axios|\\.get\\(',j))[:9]:print(j[m.start()-42:m.end()+112])
  import json
  for path in ['api/jobs/JOB00078']+sorted(set(re.findall(r'/api/[\w/-]+',j))):
   if not ('job' in path.lower() or 'vacanc' in path.lower()):continue
   _,status,body,_=read_page(urljoin(base,path),cache)
   print('response',path,status,len(body))
   if status==200:
    obj=json.loads(body)
    if isinstance(obj,dict):print('keys',list(obj)[:28])
    if isinstance(obj,list):print('total',len(obj))
    for row in (obj if isinstance(obj,list) else [obj])[:10]:
     print('role', {k:v for k,v in row.items() if k.lower() in ['jobtitle','title','id','jobid','applicationdeadline','status','organisationname']})
