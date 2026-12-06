"""Measure a run until all final input offsets are committed and outputs stabilize."""
import argparse
import json
import time
from pathlib import Path
from inspect_topics import TOPICS, snapshot


def main():
    from kafka import KafkaConsumer, TopicPartition
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--group',required=True)
    p.add_argument('--manifest',type=Path,required=True,help='Producer manifest; created when sending completes')
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--timeout',type=float,default=600)
    args=p.parse_args();start=time.monotonic()
    c=KafkaConsumer(bootstrap_servers='localhost:9092',group_id=args.group,enable_auto_commit=False,request_timeout_ms=10000,session_timeout_ms=6000)
    try:
        ids=c.partitions_for_topic(TOPICS[0]);parts=[TopicPartition(TOPICS[0],i) for i in sorted(ids or [])]
        if not parts: raise RuntimeError('No input partitions')
        outparts=[TopicPartition(t,i) for t in TOPICS[1:] for i in sorted(c.partitions_for_topic(t) or [])]
        if len(outparts)!=9: raise RuntimeError('Expected 3 partitions in each output topic')
        stable_since=None;previous=None
        while time.monotonic()-start<args.timeout:
            if not args.manifest.exists(): time.sleep(.5);continue
            manifest=json.loads(args.manifest.read_text());ends=c.end_offsets(parts)
            committed={p:c.committed(p) for p in parts}
            ready=sum(ends.values())==manifest['records'] and all(committed[p] is not None and committed[p]>=ends[p] for p in parts)
            output_ends=c.end_offsets(outparts)
            if ready and previous==output_ends:
                if stable_since is None:stable_since=time.monotonic()
                if time.monotonic()-stable_since>=5:break
            else:stable_since=None
            previous=output_ends;time.sleep(.5)
        else:raise TimeoutError('Run did not catch up and stabilize; check logs and input count')
        elapsed=time.monotonic()-start
        data=snapshot('localhost:9092',TOPICS)
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(data,indent=2)+'\n')
        metrics={'group':args.group,'elapsed_seconds_from_monitor_start':round(elapsed,3),'input_count':len(data[TOPICS[0]]),'output_counts':{t:len(data[t]) for t in TOPICS[1:]},'completion_definition':'all input offsets checkpoint-committed and output offsets stable for 5 seconds; unbounded job may still have pending event-time operations'}
        args.output.with_suffix('.metrics.json').write_text(json.dumps(metrics,indent=2)+'\n')
        print(json.dumps(metrics,indent=2))
    finally:c.close()

if __name__=='__main__':main()
