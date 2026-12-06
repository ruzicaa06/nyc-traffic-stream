"""Streamlit dashboard: consume Flink analytics and alerts directly from Kafka."""
from collections import deque
import json
import pandas as pd
import streamlit as st
from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaError

st.set_page_config(page_title='NYC Traffic Monitor',layout='wide')
st.title('NYC Traffic Monitor')
st.caption('Historical NYC DOT measurements replayed through Kafka and Apache Flink · event time in New York')
BOOTSTRAP='localhost:9092'
TOPICS=['traffic-analytics','traffic-alerts']


def connect():
    c=KafkaConsumer(bootstrap_servers=BOOTSTRAP,group_id=None,enable_auto_commit=False,auto_offset_reset='earliest',consumer_timeout_ms=1000,value_deserializer=lambda b:json.loads(b.decode('utf-8')))
    try:
        parts=[]
        for topic in TOPICS:
            ids=c.partitions_for_topic(topic)
            if not ids: raise RuntimeError(f'Missing topic {topic}. Start Kafka first.')
            parts.extend(TopicPartition(topic,i) for i in sorted(ids))
        c.assign(parts);c.seek_to_beginning(*parts)
        return c
    except Exception:
        c.close();raise

if st.sidebar.button('Reconnect / reset view'):
    if 'consumer' in st.session_state: st.session_state.consumer.close()
    for k in ['consumer','analytics','alerts']: st.session_state.pop(k,None)
    st.rerun()
if 'consumer' not in st.session_state:
    try: st.session_state.consumer=connect()
    except Exception as e: st.error(f'Kafka connection failed: {e}');st.stop()
    st.session_state.analytics=deque(maxlen=20000);st.session_state.alerts=deque(maxlen=10000)


def local_time(series):
    return (
        pd.to_datetime(series, unit='ms', utc=True)
        .dt.tz_convert('America/New_York')
        .dt.tz_localize(None)
    )
@st.fragment(run_every='1s')
def live():
    try:
        for _ in range(4):
            batch=st.session_state.consumer.poll(timeout_ms=50,max_records=1000)
            if not batch: break
            for tp, messages in batch.items():
                dest=st.session_state.analytics if tp.topic==TOPICS[0] else st.session_state.alerts
                dest.extend(m.value for m in messages)
    except (KafkaError, ValueError) as e:
        st.error(f'Consumer error: {e}. Reconnect from sidebar.');return
    a=pd.DataFrame(st.session_state.analytics); b=pd.DataFrame(st.session_state.alerts)
    c1,c2,c3=st.columns(3)
    c1.metric('Window results buffered',len(a)); c2.metric('Road links observed',a.link_id.nunique() if not a.empty else 0)
    c3.metric('Alert events buffered',len(b))
    if a.empty: st.info('Waiting for the first finalized event-time window.')
    else:
        a=a.drop_duplicates(['link_id','window_start','window_end'],keep='last').copy()
        a['window_time']=local_time(a.window_end)
        boroughs=sorted(a.borough.dropna().unique().tolist())
        selected=st.multiselect('Boroughs',boroughs,default=boroughs,key='borough_filter')
        filtered=a[a.borough.isin(selected)]
        if not filtered.empty:
            links=filtered[['link_id','link_name']].drop_duplicates('link_id').sort_values('link_id')
            labels=dict(zip(links.link_id,links.link_name)); options=list(labels)
            choice=st.selectbox('Road segment',options,format_func=lambda x:f'{x} · {labels[x]}',key='road_filter')
            segment=filtered[filtered.link_id==choice].sort_values('window_time')
            st.subheader('Speed over event time (mph)')
            st.line_chart(segment.set_index('window_time')[['avg_speed_mph','min_speed_mph','max_speed_mph']])
            st.subheader('Travel time (seconds)')
            st.line_chart(segment.set_index('window_time')['avg_travel_time_s'])
            st.subheader('Latest windows by road segment')
            recent=filtered.sort_values('window_end').drop_duplicates('link_id',keep='last')
            st.dataframe(recent[['window_time','borough','link_name','count','avg_speed_mph','slow_fraction']].sort_values('avg_speed_mph'),hide_index=True,use_container_width=True)
    st.subheader('Event-driven notifications')
    if b.empty: st.info('No notifications received yet.')
    else:
        b=b.drop_duplicates(['link_id','type','timestamp'],keep='last').copy();b['event_time']=local_time(b.timestamp)
        types=sorted(b.type.unique()); chosen=st.multiselect('Notification types',types,default=types,key='alert_filter')
        st.dataframe(b[b.type.isin(chosen)].sort_values('timestamp',ascending=False)[['event_time','type','borough','link_name','speed_mph','reason']],hide_index=True,use_container_width=True)
    st.caption('Refreshes every second. Display buffers are capped; Kafka retains the underlying output records. Reconnect to replay retained results.')

live()
