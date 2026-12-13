"""Build a reviewed dashboard snapshot from the four survey artifacts."""
import csv
import json
import sys
from survey import targets


def write_summary(rows, output):
    by_host = {row['host']:row for row in rows}
    if set(by_host) != set(targets()):
        raise ValueError('Expected one complete survey of the current targets')
    writer = csv.writer(output, lineterminator='\n')
    writer.writerow(['host','survey','roles'])
    for host, row in sorted(by_host.items()):
        writer.writerow([host, row['status'], row.get('roles','')])


if __name__ == '__main__':
    rows = [json.loads(line) for path in sys.argv[1:] for line in open(path)]
    write_summary(rows, sys.stdout)
