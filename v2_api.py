"""Read-only V2 public projections. No account fields or raw descriptions."""
import gzip
import json
import time
from functools import lru_cache
from flask import Response, request, send_from_directory
from pathlib import Path
import pandas as pd
from quality import clean, listing_dates


def register(server, jobs, visible, collapse, labels, sources):
    root = Path(__file__).parent / 'v2' / 'dist'

    @server.get('/v2/')
    @server.get('/v2/<path:file>')
    def site(file='index.html'):
        return send_from_directory(root, file)

    @lru_cache(maxsize=1)
    def distinct(minute):
        return collapse(jobs())

    @lru_cache(maxsize=8)
    def snapshot(kind, minute):
        if kind == 'sources':
            data = sources()
        else:
            df = distinct(minute)
            if kind in ('jobs','archive'):
                active = visible(df)
                df = active if kind == 'jobs' else df.loc[~df.index.isin(active.index)]
            df = df.copy()
            if 'industry' not in df:
                from quality import industry, job_function
                df['industry'] = df.company.map(industry)
                df['job_function'] = df.title.map(job_function)
            df['source'] = df.source.map(lambda k: labels.get(k,k))
            df['added'] = (df.scraped_at + pd.Timedelta(hours=2)).dt.strftime('%Y-%m-%d')
            columns = ['company','district','industry','job_function','category','source','added']
            df['experience'] = df.experience_years.map(clean)
            df['skills_text'] = df.get('skills',pd.Series('',index=df.index)).map(lambda a: ', '.join(sorted({str(t).lower() for t in a})) if isinstance(a,list) else '')
            df['pay'] = ''
            if {'salary_disclosed','salary_min','salary_max','currency'} <= set(df.columns):
                for idx,row in df.loc[df.salary_disclosed.eq(True)].iterrows():
                    code=clean(row.currency).upper()
                    lo,hi=row.salary_min,row.salary_max
                    if len(code)==3 and code.isalpha() and pd.notna(lo) and pd.notna(hi) and 0 < lo <= hi:
                        df.at[idx,'pay']=f"{code} {lo:,.0f}"+(f"–{hi:,.0f}" if hi!=lo else "")
            columns += ['experience','skills_text','pay']
            if kind in ('jobs','archive'):
                df['education'] = df.education_level.map(clean)
                df['posted'] = pd.to_datetime(df.get('posted_date',pd.Series(pd.NaT,index=df.index)),errors='coerce').dt.strftime('%Y-%m-%d')
                start, cutoff = listing_dates(df)
                df['listed'] = start.dt.strftime('%Y-%m-%d')
                df['archive_at'] = cutoff.dt.strftime('%Y-%m-%dT00:00:00+02:00')
                df['experience'] = df.experience_years.map(clean)
                if 'deadline_conflict' in df:
                    columns.append('deadline_conflict')
                columns += ['listed','archive_at','education','posted']
                df['deadline'] = df.deadline.dt.strftime('%Y-%m-%dT%H:%M:%S+02:00')
                columns += ['title','deadline','source_url']
            data = json.loads(df[columns].to_json(orient='records'))
        payload = json.dumps(dict(rows=data, updated=minute*60, boards=sorted(set(labels.values()))),
                             ensure_ascii=False, allow_nan=False).encode()
        return payload, gzip.compress(payload, compresslevel=4)

    @server.get('/v2/api/<any(jobs,insights,sources,archive):kind>')
    def api(kind):
        if kind!='jobs' and not (server.testing or request.environ.get('rj.internal_export') is True):
            return Response(status=403)
        raw, packed = snapshot(kind, int(time.time()//60))
        compress = request.accept_encodings['gzip'] > 0
        result = Response(packed if compress else raw, mimetype='application/json')
        if compress:
            result.headers['Content-Encoding'] = 'gzip'
        result.headers.update({'Cache-Control':'public, max-age=60, s-maxage=300',
                               'Vary':'Accept-Encoding','Access-Control-Allow-Origin':'*'})
        return result
