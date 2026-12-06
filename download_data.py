"""Download historical NYC DOT traffic measurements from the official API."""
import argparse
import csv
import io
import os
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = 'https://data.cityofnewyork.us/resource/i4gi-tjb9.csv'
FIELDS = 'link_id,link_name,borough,speed,travel_time,status,data_as_of'


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--start', default='2026-10-01T06:00:00')
    p.add_argument('--end', default='2026-10-01T08:00:00')
    p.add_argument('--output', type=Path, default=Path('data/traffic.csv'))
    args = p.parse_args()
    start, end = datetime.fromisoformat(args.start), datetime.fromisoformat(args.end)
    if start.tzinfo or end.tzinfo or start >= end:
        p.error('Use increasing NYC local timestamps without timezone offsets.')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temp = args.output.with_suffix('.tmp')
    page_size = 10000
    count = 0
    try:
        with temp.open('w', newline='', encoding='utf-8') as out:
            writer = csv.DictWriter(out, fieldnames=FIELDS.split(','))
            writer.writeheader()
            while True:
                query = {'$select': FIELDS, '$where': f"data_as_of >= '{start.isoformat()}' AND data_as_of < '{end.isoformat()}'", '$order': 'data_as_of,link_id,:id', '$limit': page_size, '$offset': count}
                headers = {'User-Agent': 'RNMP-traffic-homework/1.0'}
                if os.getenv('SOCRATA_APP_TOKEN'):
                    headers['X-App-Token'] = os.environ['SOCRATA_APP_TOKEN']
                with urlopen(Request(API+'?'+urlencode(query), headers=headers), timeout=90) as response:
                    rows = list(csv.DictReader(io.StringIO(response.read().decode('utf-8-sig'))))
                if rows and not set(FIELDS.split(',')).issubset(rows[0]):
                    raise ValueError('Unexpected API response columns')
                writer.writerows(rows)
                count += len(rows)
                if len(rows) < page_size:
                    break
        if count == 0:
            raise RuntimeError('No records returned. Try a different historical interval; no fake data was generated.')
        temp.replace(args.output)
    finally:
        temp.unlink(missing_ok=True)
    print(f'Downloaded {count:,} records to {args.output}')

if __name__ == '__main__':
    main()
