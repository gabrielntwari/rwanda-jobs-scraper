"""Public experience requirements, separated from job responsibilities."""
import json
import re
import zlib


def unpack(data):
    if isinstance(data, dict):
        payload = data['_data_']
        if isinstance(payload, dict):
            payload = [payload[str(i)] for i in range(len(payload))]
        data = json.loads(zlib.decompress(bytes(payload)))
    if not isinstance(data, list):
        raise ValueError('Unexpected MIFOTRA response')
    return data


def required_years(statement, qualifications):
    if statement:
        match = re.match(r"\s*(?:at least |minimum (?:of )?)?(\d+) years?\b",statement,re.I)
        if not match:
            return ''
        subset = re.search(r'\b(\d+)\b[^\d,;.]{0,65}\b(supervisory|senior|interpretation)\b',
                           statement[match.end():],re.I)
        if subset:
            return f'{match[1]}+ years incl. {subset[1]} {subset[2].lower()}'
        return match[1]+'+'
    values = [q.get('yearsOfExperience') for q in qualifications]
    if not values or not all(str(v).isdigit() for v in values):
        return ''
    years = sorted(set(map(int,values)))
    if len(years)==1:
        return str(years[0])
    return ' or '.join(map(str,years))+' years by qualification'


def profile_url(advert_id):
    """MIFOTRA's public profile selector expects a string advertisement ID."""
    import base64
    from urllib.parse import urlencode
    root = 'https://recruitment.mifotra.gov.rw'
    value = str(advert_id).strip()
    if not re.fullmatch(r'[0-9]{10}', value):
        return root
    payload = json.dumps({'id':value}, separators=(',',':')).encode()
    return root+'/?'+urlencode({'q':base64.b64encode(payload).decode('ascii')})
