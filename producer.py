"""Replay real CSV records with deterministic simulated network delays."""
import argparse
import csv
import heapq
import json
import math
import random
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

NY = ZoneInfo('America/New_York')


def read_events(path):
    events, seen, invalid, duplicates = [], set(), 0, 0
    with open(path, newline='', encoding='utf-8-sig') as f:
        for row in csv.DictReader(f):
            try:
                key = row['link_id'].strip()
                dt = datetime.fromisoformat(row['data_as_of'].replace('Z', '+00:00'))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=NY)
                ts = int(dt.timestamp()*1000)
                speed, travel = float(row['speed']), float(row['travel_time'])
                if not key or not math.isfinite(speed) or not math.isfinite(travel) or not 0 <= speed <= 120 or travel <= 0:
                    raise ValueError('invalid measurement')
                ident = (key, ts)
                if ident in seen:
                    duplicates += 1
                    continue
                seen.add(ident)
                events.append(dict(link_id=key, link_name=row.get('link_name',''), borough=row.get('borough',''), timestamp=ts, speed_mph=speed, travel_time_s=travel))
            except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
                invalid += 1
    events.sort(key=lambda e: (e['timestamp'],e['link_id']))
    print(f'Valid={len(events)} invalid={invalid} duplicate link/timestamp={duplicates}', flush=True)
    return events


def schedule(events, probability, delay_ms, seed):
    """Yield (simulated send time, event) in send order; timestamps remain intact."""
    rng = random.Random(seed)
    pending = []
    for i, event in enumerate(events):
        ts = event['timestamp']
        while pending and pending[0][0] <= ts:
            due, _, old = heapq.heappop(pending)
            yield due, old
        delay = rng.randint(1, delay_ms) if delay_ms and rng.random() < probability else 0
        heapq.heappush(pending, (ts+delay, i, event))
    while pending:
        due, _, event = heapq.heappop(pending)
        yield due, event


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', default='data/traffic.csv')
    p.add_argument('--bootstrap', default='localhost:9092')
    p.add_argument('--topic', default='traffic-input')
    p.add_argument('--speed', type=float, default=120)
    p.add_argument('--delay-probability', type=float, default=.20)
    p.add_argument('--max-delay-seconds', type=int, default=120)
    p.add_argument('--seed', type=int, default=42)
    p.add_argument('--manifest', type=Path, default=Path('runs/producer.json'))
    args = p.parse_args()
    if not math.isfinite(args.speed) or args.speed <= 0 or not 0 <= args.delay_probability <= 1 or args.max_delay_seconds < 0:
        p.error('speed must be positive; probability 0..1; delay nonnegative')
    events = read_events(args.input)
    if not events:
        p.error('No valid events')
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks='all', enable_idempotence=True, key_serializer=lambda k:k.encode(), value_serializer=lambda v:json.dumps(v,allow_nan=False).encode())
    start = time.monotonic(); origin = events[0]['timestamp']
    high = origin; disorder = 0; max_disorder = 0; count = 0; futures = []
    try:
        for due, event in schedule(events,args.delay_probability,args.max_delay_seconds*1000,args.seed):
            target = start+(due-origin)/1000/args.speed
            time.sleep(max(0,target-time.monotonic()))
            ts = event['timestamp']
            if ts < high:
                disorder += 1; max_disorder = max(max_disorder,high-ts)
            high = max(high,ts)
            futures.append(producer.send(args.topic,key=event['link_id'],value=event))
            count += 1
            if len(futures) >= 500:
                for future in futures: future.get(timeout=30)
                futures.clear()
            if count % 500 == 0: print(f'Sent {count}/{len(events)}',flush=True)
        producer.flush(timeout=30)
        for future in futures: future.get(timeout=30)
    finally:
        producer.close(timeout=30)
    result = dict(records=count, out_of_order=disorder,max_disorder_ms=max_disorder,first_event_ms=origin,last_event_ms=high,elapsed_seconds=round(time.monotonic()-start,3),seed=args.seed,speed=args.speed,max_delay_seconds=args.max_delay_seconds,delay_probability=args.delay_probability,topic=args.topic)
    args.manifest.parent.mkdir(parents=True,exist_ok=True)
    args.manifest.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))

if __name__ == '__main__': main()
