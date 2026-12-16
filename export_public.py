"""Validate the public and private dashboard projections. Never export database rows."""
import json
import sys
from pathlib import Path
from multi_page_dashboard import server

FIELDS = {
    'sources': {'Source','Latest record','Channel','Found','Added','Visible','Run (Kigali)'},
    'insights': {'company','district','industry','job_function','category','source','added','experience','skills_text','pay'},
}
FIELDS['jobs'] = FIELDS['archive'] = FIELDS['insights'] | {
    'listed','archive_at','posted','education','deadline_conflict','title','deadline','source_url'}


def export(directory):
    directory.mkdir(exist_ok=True)
    with server.test_client() as client:
        counts = {}
        for kind, fields in FIELDS.items():
            result = client.get('/v2/api/'+kind,environ_overrides={'rj.internal_export':True})
            if result.status_code != 200:
                raise RuntimeError('Feed failed: '+kind)
            data = result.get_json()
            if set(data) != {'rows','boards','updated'} or not all(
                    set(row) == fields for row in data['rows']):
                raise ValueError('Public projection changed: '+kind)
            counts[kind] = len(data['rows'])
            (directory/(kind+'.json')).write_text(json.dumps(data,ensure_ascii=False,separators=(',',':')))
        print(counts)
        if not counts['sources'] or not counts['insights'] or counts['jobs']+counts['archive']!=counts['insights']:
            raise ValueError('Incomplete publication')


if __name__=='__main__':
    export(Path(sys.argv[1]))
