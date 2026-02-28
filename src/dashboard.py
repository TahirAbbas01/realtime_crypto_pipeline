import streamlit as st
import pandas as pd
from kafka import KafkaConsumer
import json
from datetime import datetime

# Page Layout
st.set_page_config(page_title="Crypto Real-time Dashboard", layout="wide")
st.title("📈 BTC/USDT Real-time Aggregates (Spark Processed)")

# Kafka Consumer Setup
@st.cache_resource
def get_consumer():
    return KafkaConsumer(
        'aggregated_events',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest', # Purana data bhi uthaye ga
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )

consumer = get_consumer()

# Session state mein data save karne ke liye
if 'data_list' not in st.session_state:
    st.session_state.data_list = []

# Empty container jo har naye message par refresh hoga
placeholder = st.empty()

# Real-time Loop
for message in consumer:
    # Naya data list mein shamil karein
    st.session_state.data_list.append(message.value)
    
    # DataFrame banayein aur sirf latest 50 records rakhein taake dashboard fast rahe
    df = pd.DataFrame(st.session_state.data_list).tail(50)
    
    # Time column ko sahi format mein convert karein
    df['time'] = pd.to_datetime(df['time'])
    
    with placeholder.container():
        # --- Section 1: KPI Metrics ---
        latest_avg = df.iloc[-1]['average_price']
        prev_avg = df.iloc[-2]['average_price'] if len(df) > 1 else latest_avg
        delta = latest_avg - prev_avg

        st.metric(label="Latest 5-Min Average Price", 
                  value=f"${latest_avg:,.2f}", 
                  delta=f"{delta:.4f}")

        st.divider()

        # --- Section 2: Visuals (Graph & Table) ---
        col1, col2 = st.columns([2, 1]) # 2:1 ka ratio rakha hai
        
        with col1:
            st.subheader("Price Trend (Windowed Average)")
            # Line chart jo time ke hisab se price dikhaye ga
            st.line_chart(df.set_index("time")["average_price"])
            
        with col2:
            st.subheader("Recent Aggregates Table")
            # Table jo latest data upar dikhaye ga
            st.dataframe(
                df[['time', 'average_price', 'symbol']].sort_values(by='time', ascending=False), 
                hide_index=True, 
                use_container_width=True
            )

        # System Status in Sidebar
        st.sidebar.header("System Status")
        st.sidebar.success(f"Connected to Kafka\nTopic: aggregated_events")
        st.sidebar.info(f"Last update: {datetime.now().strftime('%H:%M:%S')}")