"""Compare actual output snapshots as multisets (ignore Kafka interleaving)."""
import argparse
import json
from collections import Counter
from pathlib import Path


def canonical(records):
    return Counter(json.dumps(r,sort_keys=True,separators=(',',':')) for r in records)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('latest',type=Path);p.add_argument('earliest',type=Path)
    args=p.parse_args(); a=json.loads(args.latest.read_text());b=json.loads(args.earliest.read_text())
    for topic in sorted(a.keys()|b.keys()):
        x,y=canonical(a.get(topic,[])),canonical(b.get(topic,[]))
        print(f'{topic}: latest={sum(x.values())} earliest={sum(y.values())} identical={x==y}')
        print(f'  only latest={sum((x-y).values())}, only earliest={sum((y-x).values())}')
        for label,diff in [('latest',x-y),('earliest',y-x)]:
            for item,n in list(diff.items())[:2]: print(f'  example only {label} ({n}): {item}')
        if topic=='traffic-analytics':
            for label,records in [('latest',a.get(topic,[])),('earliest',b.get(topic,[]))]:
                if records: print(f'  {label} max finalized window_end={max(r["window_end"] for r in records)}')
    print('Compare separately measured durations from experiment logs; snapshot equality does not prove that pending timers/windows completed.')

if __name__=='__main__': main()
