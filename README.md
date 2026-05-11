# News Pulse — SE446 Big Data Challenge

A laptop-friendly big-data pipeline for live news monitoring:

**RSS ingest → Spark Structured Streaming transform → LLM summary → Streamlit dashboard**

This project directly satisfies the challenge requirements: an RSS ingester writes JSON-lines files, Spark uses `spark.readStream` and `writeStream` memory sinks for three aggregations, and Streamlit displays source mix, hourly volume, top words, and a defensive LLM/fallback summary.

## 1. Setup

```bash
java -version   # JDK 11 or 17 required
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Optional LLM key:

```bash
export OPENAI_API_KEY="sk-..."
# or
export ANTHROPIC_API_KEY="sk-..."
```

If no API key is set, the dashboard uses a keyword-only fallback summary and does not crash.

## 2. Run the pipeline

### Recommended demo mode: one Streamlit process starts Spark streaming

```bash
streamlit run app.py
```

Then click **Pull one RSS batch now**, or run the ingester continuously in another terminal:

```bash
python ingester.py
```

The app refreshes every 10 seconds.

### Separate streaming job mode

Terminal 1:

```bash
python ingester.py
```

Terminal 2:

```bash
python streaming_job.py
```

Terminal 3:

```bash
streamlit run app.py
```

Note: Spark memory sinks are session-local. For the most reliable local demo, use the recommended mode where Streamlit starts the streaming queries inside its Spark session.

## 3. Files

- `ingester.py` — pulls 5 RSS feeds, tolerates dead feeds, writes JSONL records to `data/incoming/`.
- `streaming_job.py` — builds the Spark session and starts `by_source`, `by_window`, and `top_words` memory-sink streaming queries.
- `llm_summary.py` — sends top keywords to OpenAI or Anthropic if configured; otherwise returns a safe fallback.
- `app.py` — Streamlit dashboard with bar chart, line chart, top-word table, summary panel, and reflection.
- `reflection.txt` — required T5 scaling reflection.

## 4. GitHub submission commands

```bash
git init
git add .
git commit -m "Complete News Pulse big data challenge"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/news-pulse.git
git push -u origin main
```

## 5. One-paragraph demo insight example

The current news pulse is summarized by the top live keywords and source counts. The source chart shows which feed is contributing the most headlines, the hourly line chart shows the current volume trend, and the keyword table highlights repeated topics across outlets. The LLM panel turns those keywords into a short editorial-style summary while the fallback keeps the dashboard working even without an API key.
