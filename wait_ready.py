"""Wait until a fresh Flink group has checkpointed initial offsets for all partitions."""
import argparse
import time


def main():
    from kafka import KafkaConsumer, TopicPartition
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--group',required=True);p.add_argument('--topic',default='traffic-input');p.add_argument('--timeout',type=int,default=90)
    args=p.parse_args()
    c=KafkaConsumer(bootstrap_servers='localhost:9092',group_id=args.group,enable_auto_commit=False,request_timeout_ms=10000,session_timeout_ms=6000)
    try:
        ids=c.partitions_for_topic(args.topic)
        if not ids: raise RuntimeError('Input topic not found')
        parts=[TopicPartition(args.topic,i) for i in sorted(ids)]
        until=time.monotonic()+args.timeout
        while time.monotonic()<until:
            values=[c.committed(part) for part in parts]
            if all(v is not None for v in values):
                print(f'Checkpointed offsets for {args.group}: {values}');return
            time.sleep(1)
        raise TimeoutError('No initial checkpoint offsets; inspect Flink logs. Do not start producer yet.')
    finally: c.close()

if __name__=='__main__': main()
