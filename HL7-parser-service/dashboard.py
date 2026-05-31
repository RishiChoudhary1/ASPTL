import time
import subprocess
import sys
import random
from datetime import datetime
import streamlit as st
import redis
import pymongo
import pandas as pd

# Import your existing HL7 generator so Streamlit can fire the load test
from producer import generate_hl7_adt 

# 1. Page Config
st.set_page_config(page_title="HL7 Control Plane", page_icon="", layout="wide")

# 2. Database Connections
@st.cache_resource
def get_connections():
    r = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)
    m = pymongo.MongoClient("mongodb://localhost:27017/")
    return r, m["healthcare_pipeline"]

redis_client, db = get_connections()
patients_collection = db["fhir_patients"]
benchmarks_collection = db["benchmarks"] # NEW: A collection just for our speed tests

# 3. State Management (Keeps track of invisible background workers & timers)
if 'worker_processes' not in st.session_state:
    st.session_state.worker_processes = []
if 'test_active' not in st.session_state:
    st.session_state.test_active = False
if 'test_start_time' not in st.session_state:
    st.session_state.test_start_time = None
if 'test_volume' not in st.session_state:
    st.session_state.test_volume = 0

# ==========================================
# SIDEBAR: THE CONTROL PLANE
# ==========================================
st.sidebar.title("Control Plane")

st.sidebar.subheader("1. Compute Cluster")
num_workers = st.sidebar.slider("Workers to Deploy", 1, 20, 5)

if st.sidebar.button("Deploy Workers"):
    # First, kill any existing background workers so we don't accidentally run 100 of them
    for p in st.session_state.worker_processes:
        p.terminate()
    st.session_state.worker_processes = []
    
    # Spawn the requested number of new workers invisibly in the background
    for _ in range(num_workers):
        # sys.executable ensures it uses your (venv) Python
        p = subprocess.Popen([sys.executable, "worker.py"]) 
        st.session_state.worker_processes.append(p)
    st.sidebar.success(f"Deployed {num_workers} worker node(s)!")

if st.sidebar.button("Kill All Workers"):
    for p in st.session_state.worker_processes:
        p.terminate()
    st.session_state.worker_processes = []
    st.sidebar.warning("Cluster spun down. All workers terminated.")

st.sidebar.divider()

st.sidebar.subheader("2. Load Generator")
stress_volume = st.sidebar.number_input("Message Volume", min_value=1000, max_value=200000, value=10000, step=1000)

if st.sidebar.button("Run Firehose"):
    pipe = redis_client.pipeline()
    for i in range(stress_volume):
        if random.random() < 0.05: # 5% corruption rate
            pipe.lpush('hl7_ingestion_queue', f"CORRUPTED_MESSAGE_{i}|MISSING_FIELDS|CRASH_TEST")
        else:
            pipe.lpush('hl7_ingestion_queue', generate_hl7_adt())
    pipe.execute()
    
    # Start the stopwatch!
    st.session_state.test_active = True
    st.session_state.test_start_time = time.time()
    st.session_state.test_volume = stress_volume
    st.sidebar.success(f"Injected {stress_volume} messages instantly!")

# ==========================================
# MAIN UI: LIVE TELEMETRY
# ==========================================
st.title("Enterprise Distributed Pipeline")
st.caption(f"Active Worker Nodes in Background: **{len(st.session_state.worker_processes)}**")

# Fetch live metrics
queue_backlog = redis_client.llen('hl7_ingestion_queue')
dlq_backlog = redis_client.llen('hl7_dlq')
total_processed = patients_collection.count_documents({})

col1, col2, col3 = st.columns(3)
col1.metric("Queue Backlog", queue_backlog)
col2.metric("Saved to MongoDB", total_processed)
col3.metric("DLQ (Corrupted)", dlq_backlog)

# --- BENCHMARK TRACKER LOGIC ---
# If a test is running and the queue finally hits 0, stop the clock!
if st.session_state.test_active and queue_backlog == 0:
    duration = round(time.time() - st.session_state.test_start_time, 2)
    msgs_per_sec = round(st.session_state.test_volume / duration, 2) if duration > 0 else 0
    
    # Save the result to MongoDB
    benchmarks_collection.insert_one({
        "Date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "Workers": len(st.session_state.worker_processes),
        "Volume": st.session_state.test_volume,
        "Duration (Sec)": duration,
        "Msgs / Sec": msgs_per_sec
    })
    
    st.session_state.test_active = False
    st.toast(f"Benchmark Complete: {msgs_per_sec} msgs/sec!")

st.divider()

# --- HISTORICAL LEADERBOARD ---
st.subheader("Performance Benchmarks")
# Fetch the latest 10 benchmarks from MongoDB
benchmarks = list(benchmarks_collection.find().sort("_id", -1).limit(10))

if benchmarks:
    # Convert to Pandas DataFrame for a beautiful table, drop the ugly Mongo ID
    b_df = pd.DataFrame(benchmarks).drop(columns=['_id'])
    st.dataframe(b_df, use_container_width=True)
else:
    st.info("No benchmarks recorded yet. Deploy some workers, run the firehose, and let the queue drain to 0!")

# Refresh the dashboard every 1 second
time.sleep(1)
st.rerun()