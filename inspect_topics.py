"""Read a finite snapshot of Kafka topics without changing consumer-group offsets."""
import argparse
import json
import time
from pathlib import Path

TOPICS = ['traffic-input','traffic-analytics','traffic-alerts','traffic-late']


def snapshot(bootstrap, topics):
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False, group_id=None, auto_offset_reset='earliest', value_deserializer=lambda b:json.loads(b))
    try:
        partitions = []
        for topic in topics:
            ids = consumer.partitions_for_topic(topic)
            if not ids: raise RuntimeError(f'No partitions for {topic}; run start.sh first')
            partitions.extend(TopicPartition(topic,i) for i in sorted(ids))
        consumer.assign(partitions)
        starts, ends = consumer.beginning_offsets(partitions), consumer.end_offsets(partitions)
        for part in partitions: consumer.seek(part,starts[part])
        records = {topic:[] for topic in topics}
        pending = set(p for p in partitions if starts[p]<ends[p])
        deadline = time.monotonic()+60
        while pending:
            batch = consumer.poll(timeout_ms=500,max_records=2000)
            for part, items in batch.items():
                for item in items:
                    if item.offset<ends[part]: records[part.topic].append(item.value)
            pending = {p for p in pending if consumer.position(p)<ends[p]}
            if time.monotonic()>deadline: raise TimeoutError('Snapshot did not finish within 60s')
        return records
    finally: consumer.close()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bootstrap',default='localhost:9092')
    p.add_argument('--output',type=Path,required=True)
    args=p.parse_args(); data=snapshot(args.bootstrap,TOPICS)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(data,indent=2)+'\n')
    print({k:len(v) for k,v in data.items()})

if __name__=='__main__': main()
