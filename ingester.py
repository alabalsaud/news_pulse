"""News Pulse RSS ingester.
Pulls 4+ RSS feeds every 30-60 seconds and writes JSONL batches to data/incoming/.
"""
import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List

import feedparser

INCOMING = os.path.join("data", "incoming")
os.makedirs(INCOMING, exist_ok=True)

FEEDS: Dict[str, str] = {
    "BBC World": "https://feeds.bbci.co.uk/news/world/rss.xml",
    "Reuters World": "https://www.reutersagency.com/feed/?best-topics=world&post_type=best",
    "NPR News": "https://feeds.npr.org/1001/rss.xml",
    "Al Jazeera": "https://www.aljazeera.com/xml/rss/all.xml",
    "NYTimes World": "https://rss.nytimes.com/services/xml/rss/nyt/World.xml",
}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_text(value: str) -> str:
    return " ".join((value or "").split())


def pull_once(tick: int) -> int:
    rows: List[dict] = []

    for source, url in FEEDS.items():
        try:
            parsed = feedparser.parse(url)
            if getattr(parsed, "bozo", False):
                print(f"Warning: feed issue for {source}: {getattr(parsed, 'bozo_exception', '')}")

            for entry in parsed.entries[:25]:
                title = clean_text(entry.get("title", ""))
                link = entry.get("link", "")
                if not title:
                    continue
                rows.append({
                    "source": source,
                    "title": title,
                    "url": link,
                    "ts": now_iso(),
                })
        except Exception as exc:  # dead-feed tolerant by requirement
            print(f"Feed failed but ingester continues: {source} -> {exc}")

    if not rows:
        print("No rows pulled this tick; no file written.")
        return 0

    tmp_path = os.path.join(INCOMING, f"batch_{tick:06d}.json.tmp")
    final_path = os.path.join(INCOMING, f"batch_{tick:06d}.json")
    with open(tmp_path, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    os.replace(tmp_path, final_path)
    print(f"Wrote {len(rows)} rows to {final_path}")
    return len(rows)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Pull RSS feeds into JSONL batches.")
    parser.add_argument("--once", action="store_true", help="Pull one batch and exit.")
    args = parser.parse_args()

    tick = 0
    interval_seconds = int(os.getenv("NEWS_PULSE_INTERVAL", "60"))
    while True:
        pull_once(tick)
        tick += 1
        if args.once:
            break
        time.sleep(interval_seconds)
