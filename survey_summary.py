"""Summarize one complete weekly survey. Include candidate links for review."""
import csv
import json
import sys
from urllib.parse import urlsplit
from survey import targets
from discover import ATS


def candidate(host, row):
    for url in [row.get('discovered'), *row.get('candidates',[]), *row.get('careers',[])]:
        if not url or len(url)>300 or any(c.isspace() for c in url):
            continue
        try:
            u=urlsplit(url)
        except ValueError:
            continue
        if u.scheme!='https' or not u.hostname or u.hostname!=u.netloc or u.query or u.fragment:
            continue
        root=host.removeprefix('www.')
        if u.hostname==root or u.hostname.endswith('.'+root) or any(
                u.hostname.endswith('.'+provider) for provider in ATS):
            return url
    return ''


def write_summary(rows, output):
    by_host = {row['host']:row for row in rows}
    if len(rows)!=len(by_host) or set(by_host) != set(targets()):
        raise ValueError('Expected one complete survey of the current targets')
    writer = csv.writer(output, lineterminator='\n')
    writer.writerow(['host','survey','roles','career_candidate'])
    for host, row in sorted(by_host.items()):
        writer.writerow([host, row['status'], row.get('roles',''),candidate(host,row)])


if __name__ == '__main__':
    rows = []
    for path in sys.argv[1:]:
        with open(path) as stream:
            rows.extend(json.loads(line) for line in stream)
    write_summary(rows, sys.stdout)
