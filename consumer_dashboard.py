import streamlit as st
from kafka import KafkaConsumer
import json, pandas as pd, plotly.express as px
import time

st.set_page_config(page_title="Real-Time Dashboard", layout="wide")
st.title("📈 Real-Time Data Analytics Dashboard")

if "data_buffer" not in st.session_state:
    st.session_state.data_buffer = []

@st.cache_resource
def get_consumer():
    return KafkaConsumer(
        'realtime-data',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=1000
    )

consumer = get_consumer()

messages = consumer.poll(timeout_ms=1000)

for tp, msgs in messages.items():
    for msg in msgs:
        record = msg.value
        st.session_state.data_buffer.append(record)

st.session_state.data_buffer = st.session_state.data_buffer[-100:]

if st.session_state.data_buffer:
    df = pd.DataFrame(st.session_state.data_buffer)

    if 'timestamp' in df.columns:
        df['timestamp'] = pd.to_datetime(df['timestamp'])

        fig = px.line(df, x='timestamp', y='temperature',
                      title='Live Temperature Chart')

        st.plotly_chart(fig, use_container_width=True)
    else:
        st.error("Missing 'timestamp' field")
else:
    st.warning("Waiting for data from Kafka...")

# ✅ Refresh safely
time.sleep(2)
st.rerun()