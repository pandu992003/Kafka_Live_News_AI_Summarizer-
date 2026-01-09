#!/usr/bin/env python3
"""
rss_producer.py

- Polls a list of RSS feeds (global + India + reddit) at a configurable interval.
- Deduplicates persistently using SQLite so restarts won't re-send old items.
- Produces new entries to Kafka topic (default: "rss.raw").
- Configurable via environment variables or .env file.

Requirements:
  pip install confluent-kafka feedparser python-dotenv

Run:
  KAFKA_BOOTSTRAP_SERVERS=localhost:29092 python rss_producer.py
"""

import os
import time
import json
import signal
import logging
import sqlite3
from datetime import datetime
from typing import List, Dict, Optional

import feedparser
from confluent_kafka import Producer
from dotenv import load_dotenv

# load .env if present
load_dotenv()

# CONFIG (env-overridable)
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "rss.raw")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))         # seconds between polls
SQLITE_DB = os.getenv("RSS_SQLITE_DB", "rss_seen.db")
BATCH_FLUSH_INTERVAL = float(os.getenv("BATCH_FLUSH_INTERVAL_SEC", "5"))  # flush producer every N seconds
SEEN_RETENTION_DAYS = int(os.getenv("SEEN_RETENTION_DAYS", "30"))    # prune seen table older than this
MAX_SEEN_ROWS = int(os.getenv("MAX_SEEN_ROWS", "200000"))            # trim if seen table too large

# Curated RSS feeds (global + India + reddit)
FEEDS: List[Dict[str, str]] = [
    {"name": "CNN", "url": "https://rss.cnn.com/rss/edition.rss"},
    {"name": "BBC World", "url": "http://feeds.bbci.co.uk/news/world/rss.xml"},
    {"name": "Reuters Top News", "url": "https://www.reuters.com/tools/rss"},
    {"name": "NYTimes World", "url": "https://rss.nytimes.com/services/xml/rss/nyt/World.xml"},
    {"name": "Al Jazeera", "url": "https://www.aljazeera.com/xml/rss/all.xml"},
    {"name": "AP Top News", "url": "https://apnews.com/hub/ap-top-news?outputType=xml"},
    {"name": "GoogleNews-Global", "url": "https://news.google.com/rss?hl=en-US&gl=US&ceid=US:en"},
    {"name": "GoogleNews-India", "url": "https://news.google.com/rss?hl=en-IN&gl=IN&ceid=IN:en"},
    {"name": "Reddit r/news", "url": "https://www.reddit.com/r/news/.rss"},
    {"name": "The Hindu (India) - World", "url": "https://www.thehindu.com/news/international/feeder/default.rss"},
    {"name": "Times of India - Top Stories", "url": "https://timesofindia.indiatimes.com/rssfeedstopstories.cms"},
    # You can add or remove feeds below.
]

# Logging
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("rss_producer")

# Graceful shutdown
running = True


def handle_sigterm(signum, frame):
    global running
    log.info("Shutdown signal received, exiting...")
    running = False


signal.signal(signal.SIGINT, handle_sigterm)
signal.signal(signal.SIGTERM, handle_sigterm)


class SeenDB:
    """Simple persistent dedupe store using SQLite."""
    def __init__(self, path: str):
        self.path = path
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self._init_table()

    def _init_table(self):
        cur = self.conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS seen (
                id TEXT PRIMARY KEY,
                feed TEXT,
                title TEXT,
                published_ts INTEGER,
                inserted_ts INTEGER
            )
            """
        )
        cur.execute("CREATE INDEX IF NOT EXISTS idx_inserted ON seen(inserted_ts)")
        self.conn.commit()

    def add(self, mid: str, feed: str, title: str, published_ts: Optional[int]):
        try:
            cur = self.conn.cursor()
            cur.execute(
                "INSERT OR IGNORE INTO seen (id, feed, title, published_ts, inserted_ts) VALUES (?, ?, ?, ?, ?)",
                (mid, feed, title, published_ts if published_ts is not None else 0, int(time.time())),
            )
            self.conn.commit()
            return cur.rowcount > 0
        except Exception:
            log.exception("Error inserting seen id")
            return False

    def exists(self, mid: str) -> bool:
        cur = self.conn.cursor()
        cur.execute("SELECT 1 FROM seen WHERE id = ? LIMIT 1", (mid,))
        return cur.fetchone() is not None

    def prune(self, keep_days: int = SEEN_RETENTION_DAYS, max_rows: int = MAX_SEEN_ROWS):
        """Remove old rows by inserted_ts and trim if too many rows exist."""
        cutoff = int(time.time()) - keep_days * 24 * 3600
        try:
            cur = self.conn.cursor()
            cur.execute("DELETE FROM seen WHERE inserted_ts < ?", (cutoff,))
            self.conn.commit()
            # Trim to max rows if needed
            cur.execute("SELECT COUNT(*) FROM seen")
            count = cur.fetchone()[0]
            if count > max_rows:
                # delete oldest (count - max_rows)
                to_delete = count - max_rows
                cur.execute(
                    "DELETE FROM seen WHERE id IN (SELECT id FROM seen ORDER BY inserted_ts ASC LIMIT ?)",
                    (to_delete,),
                )
                self.conn.commit()
            log.debug("Prune finished (kept rows <= %s)", max_rows)
        except Exception:
            log.exception("Error pruning seen table")


def make_producer(bootstrap_servers: str) -> Producer:
    conf = {
        "bootstrap.servers": bootstrap_servers,
        # optional: set linger.ms, batch.num.messages etc for throughput tuning
    }
    p = Producer(conf)
    return p


def safe_get_id(entry) -> str:
    # Use id if present, otherwise link, otherwise title+published
    mid = entry.get("id") or entry.get("guid") or entry.get("link")
    if not mid:
        mid = f"{entry.get('title','')}_{entry.get('published','')}"
    return str(mid)


def parse_published(entry) -> Optional[int]:
    # Convert published_parsed (struct_time) to epoch if available
    try:
        pub = entry.get("published_parsed") or entry.get("updated_parsed")
        if pub:
            return int(time.mktime(pub))
    except Exception:
        pass
    return None


def entry_to_message(entry: dict, feed_meta: dict) -> dict:
    """Normalize feedparser entry to a JSON-serializable message dict."""
    msg = {
        "id": safe_get_id(entry),
        "feed_name": feed_meta.get("name"),
        "feed_url": feed_meta.get("url"),
        "title": entry.get("title"),
        "summary": entry.get("summary") or entry.get("description") or "",
        "link": entry.get("link"),
        "authors": entry.get("author") or entry.get("authors") or None,
        "published": entry.get("published"),
        "published_ts": parse_published(entry),
        "raw": {k: entry.get(k) for k in entry.keys()},
        "ingest_ts": int(time.time()),
    }
    return msg


def produce_entry(producer: Producer, topic: str, message: dict, key: Optional[str] = None):
    value = json.dumps(message, default=str, ensure_ascii=False)
    try:
        producer.produce(topic, key=key or message.get("id"), value=value)
    except BufferError:
        log.warning("Producer buffer full; flushing and retrying")
        producer.flush()
        producer.produce(topic, key=key or message.get("id"), value=value)


def poll_feed(feed_meta: dict, seen_db: SeenDB, producer: Producer, topic: str):
    url = feed_meta["url"]
    name = feed_meta.get("name", url)
    try:
        parsed = feedparser.parse(url)
    except Exception:
        log.exception("Failed to parse feed %s", url)
        return 0

    if parsed.bozo:
        log.debug("Feed %s returned bozo=%s (might be malformed): %s", name, parsed.bozo, getattr(parsed, "bozo_exception", None))

    new_count = 0
    entries = parsed.entries or []
    # iterate newest first to send older items first (so Kafka sees chronological)
    for entry in reversed(entries):
        mid = safe_get_id(entry)
        if seen_db.exists(mid):
            continue
        msg = entry_to_message(entry, feed_meta)
        produced = False
        try:
            # persist dedupe BEFORE produce to avoid duplicates if crash after produce?
            # We add and then produce; if produce fails, the message might be missing; this is acceptable for RSS.
            added = seen_db.add(mid, name, msg.get("title") or "", msg.get("published_ts"))
            if added:
                produce_entry(producer, topic, msg, key=mid)
                new_count += 1
                produced = True
        except Exception:
            log.exception("Error handling entry from feed %s", name)
            # if we produced before error, ok; if not, we continue and leave it unmarked (so it'll retry next poll)
            if produced:
                pass
    return new_count


def main_loop(feeds: List[Dict[str, str]]):
    global running
    seen_db = SeenDB(SQLITE_DB)
    producer = make_producer(KAFKA_BOOTSTRAP_SERVERS)
    last_flush = time.time()

    log.info("Starting RSS producer. Poll interval=%s s. Topic=%s", POLL_INTERVAL, KAFKA_TOPIC)
    # initial prune
    seen_db.prune()

    while running:
        total_new = 0
        start = time.time()
        for feed_meta in feeds:
            try:
                n = poll_feed(feed_meta, seen_db, producer, KAFKA_TOPIC)
                if n:
                    log.info("Feed %s produced %d new items", feed_meta.get("name"), n)
                total_new += n
            except Exception:
                log.exception("Error polling feed %s", feed_meta.get("url"))
        # flush periodically (or when new items)
        if time.time() - last_flush > BATCH_FLUSH_INTERVAL:
            try:
                producer.flush()
            except Exception:
                log.exception("Error flushing producer")
            last_flush = time.time()

        elapsed = time.time() - start
        # prune periodically if few new items
        if total_new == 0:
            seen_db.prune()

        sleep_for = max(1, POLL_INTERVAL - elapsed)
        # Respect signals during long sleep by chunked sleep
        end_sleep = time.time() + sleep_for
        while running and time.time() < end_sleep:
            time.sleep(0.5)

    # shutdown: final flush and close
    try:
        log.info("Final flush...")
        producer.flush(5)
    except Exception:
        pass
    try:
        seen_db.conn.close()
    except Exception:
        pass
    log.info("Exited.")


if __name__ == "__main__":
    main_loop(FEEDS)
