"""Streamlit dashboard for News Pulse.
Run: streamlit run app.py
"""
import os
import subprocess
import sys
import time

import pandas as pd
import streamlit as st

from llm_summary import summarize_keywords
from streaming_job import get_spark, start_queries

st.set_page_config(page_title="News Pulse", layout="wide")
st.title("News Pulse - Live RSS Big Data Dashboard")

# Auto refresh every 10 seconds without extra dependencies.
st.markdown("<meta http-equiv='refresh' content='10'>", unsafe_allow_html=True)

@st.cache_resource
def spark_and_queries():
    spark = get_spark("NewsPulseStreamlit")
    queries = start_queries(spark)
    return spark, queries

spark, queries = spark_and_queries()

st.caption("This app uses spark.readStream + writeStream memory sinks: by_source, by_window, top_words.")

if st.button("Pull one RSS batch now"):
    result = subprocess.run([sys.executable, "ingester.py", "--once"], env={**os.environ, "NEWS_PULSE_INTERVAL": "999999"}, timeout=35)
    st.write(f"Ingester command exited with code {result.returncode}. For continuous ingestion, run `python ingester.py` in another terminal.")

# Give Spark a moment to process newly dropped files.
time.sleep(1)
for q in queries:
    try:
        q.processAllAvailable()
    except Exception:
        pass


def safe_sql(query: str) -> pd.DataFrame:
    try:
        return spark.sql(query).toPandas()
    except Exception as exc:
        st.warning(f"Table not ready yet for query `{query}`: {exc}")
        return pd.DataFrame()

by_source = safe_sql("SELECT source, count FROM by_source ORDER BY count DESC")
by_window = safe_sql("SELECT hour_start, hour_end, count FROM by_window ORDER BY hour_start")
top_words = safe_sql("SELECT word, count FROM top_words ORDER BY count DESC LIMIT 10")
top_15 = safe_sql("SELECT word, count FROM top_words ORDER BY count DESC LIMIT 15")

left, right = st.columns(2)
with left:
    st.subheader("Headline Count per Source")
    if by_source.empty:
        st.info("Waiting for RSS files in data/incoming/. Run `python ingester.py` or click the button above.")
    else:
        st.bar_chart(by_source.set_index("source"))

with right:
    st.subheader("Headline Volume by 1-Hour Window")
    if by_window.empty:
        st.info("Waiting for timestamped records.")
    else:
        chart_df = by_window.copy()
        chart_df["hour_start"] = pd.to_datetime(chart_df["hour_start"])
        st.line_chart(chart_df.set_index("hour_start")[["count"]])

st.subheader("Top 10 Keywords")
st.dataframe(top_words, use_container_width=True)

st.subheader("LLM Thematic Summary")
keyword_pairs = [] if top_15.empty else list(top_15.itertuples(index=False, name=None))
st.write(summarize_keywords(keyword_pairs))

st.subheader("Reflection")
try:
    with open("reflection.txt", "r", encoding="utf-8") as f:
        st.info(f.read())
except FileNotFoundError:
    st.info("Reflection file not found.")
