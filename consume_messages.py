import argparse
from kafka import KafkaConsumer

p=argparse.ArgumentParser();p.add_argument('topic',nargs='?',default='traffic-input');args=p.parse_args()
c=KafkaConsumer(args.topic,bootstrap_servers='localhost:9092',group_id=None,auto_offset_reset='earliest',enable_auto_commit=False)
try:
    for m in c: print(f'{m.partition}:{m.offset} key={m.key!r} {m.value.decode()}',flush=True)
except KeyboardInterrupt: pass
finally: c.close()
