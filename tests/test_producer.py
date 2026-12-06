import csv
import tempfile
import unittest
from pathlib import Path
from producer import read_events,schedule

class ReplayTests(unittest.TestCase):
    def test_schedule_is_deterministic_and_bounded(self):
        events=[{'timestamp':i*1000,'link_id':str(i%3)} for i in range(100)]
        a=list(schedule(events,.8,8000,42));b=list(schedule(events,.8,8000,42))
        self.assertEqual(a,b)
        self.assertEqual(len(a),len(events))
        self.assertEqual(sorted(e['timestamp'] for _,e in a),[e['timestamp'] for e in events])
        self.assertEqual([t for t,_ in a],sorted(t for t,_ in a))
        high=-1;disorder=[]
        for due,event in a:
            self.assertGreaterEqual(due,event['timestamp']);self.assertLessEqual(due-event['timestamp'],8000)
            disorder.append(high-event['timestamp']);high=max(high,event['timestamp'])
        self.assertGreater(max(disorder),0);self.assertLessEqual(max(disorder),8000)
    def test_no_delay(self):
        events=[{'timestamp':i} for i in range(5)]
        self.assertEqual(list(schedule(events,0,100,1)),[(i,e) for i,e in enumerate(events)])
    def test_clean_sort_timezone(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'input.csv'
            p.write_text('link_id,link_name,borough,speed,travel_time,data_as_of\n1,Road,Queens,20,30,2026-10-01T06:05:00\n2,Road,Queens,15,20,2026-10-01T06:00:00\n2,Road,Queens,15,20,2026-10-01T06:00:00\n3,Road,Queens,NaN,30,2026-10-01T06:00:00\n')
            events=read_events(p);self.assertEqual(len(events),2);self.assertEqual(events[0]['link_id'],'2')
            self.assertEqual(events[1]['timestamp']-events[0]['timestamp'],300000)
            from datetime import datetime,timezone
            self.assertEqual(datetime.fromtimestamp(events[0]['timestamp']/1000,timezone.utc).hour,10)

if __name__=='__main__':unittest.main()
