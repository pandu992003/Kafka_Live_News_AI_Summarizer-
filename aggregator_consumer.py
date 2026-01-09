# aggregator_consumer.py
import time
import json
from datetime import datetime, timedelta
from kafka_client import make_consumer, make_producer
from config import INPUT_TOPIC, TRENDING_TOPIC, REDIS_URL, WINDOW_MINUTES, SPIKE_FACTOR, TOP_K, ARTICLES_PER_KEYWORD
import redis
from utils import extract_keywords, safe_text

consumer = make_consumer(topic=INPUT_TOPIC, group_id="aggregator-group", auto_offset_reset='latest')
producer = make_producer()
r = redis.from_url(REDIS_URL)

# Keys:
# counts:{keyword}:{YYYYMMDDHHMM}  -> int
# articles:{keyword} -> list of JSON strings (LPUSH)
# summary:{keyword} -> string (set by summarizer)

def minute_str(ts=None):
    return (datetime.utcfromtimestamp(ts) if ts else datetime.utcnow()).strftime("%Y%m%d%H%M")

def get_recent_minutes(n=WINDOW_MINUTES):
    now = datetime.utcnow()
    return [(now - timedelta(minutes=i)).strftime("%Y%m%d%H%M") for i in range(0, n)]

def publish_trending(kw, current, baseline, sample_articles):
    ev = {
        "keyword": kw,
        "current_count": current,
        "baseline": baseline,
        "time": minute_str(),
        "sample_articles": sample_articles
    }
    producer.send(TRENDING_TOPIC, ev)
    producer.flush()
    print("Published trending:", ev)

print("Aggregator listening to", INPUT_TOPIC)
for msg in consumer:
    try:
        record = msg.value
        title = safe_text(record.get("title"))
        summary = safe_text(record.get("summary") or record.get("description"))
        text = f"{title} {summary}"
        keywords = extract_keywords(text, top_n=5)
        cur_min = minute_str()
        for kw in keywords:
            # increment count for current minute
            cnt_key = f"counts:{kw}:{cur_min}"
            r.incr(cnt_key, 1)
            # set TTL for counts keys (keep at least WINDOW_MINUTES * 3 minutes)
            r.expire(cnt_key, WINDOW_MINUTES * 60 * 3)
            # push sample article
            art_key = f"articles:{kw}"
            sample = {"title": title, "url": record.get("link"), "ts": record.get("ingest_ts") or int(time.time())}
            r.lpush(art_key, json.dumps(sample))
            r.ltrim(art_key, 0, ARTICLES_PER_KEYWORD-1)

            # compute baseline = avg of previous WINDOW_MINUTES-1 minutes (exclude current)
            minutes = get_recent_minutes(WINDOW_MINUTES)
            vals = []
            for m in minutes:
                if m == cur_min:
                    continue
                v = r.get(f"counts:{kw}:{m}")
                vals.append(int(v) if v else 0)
            baseline = sum(vals) / max(1, len(vals))
            current = int(r.get(cnt_key) or 0)

            spike = False
            if baseline == 0:
                if current >= 3:
                    spike = True
            else:
                if current > baseline * SPIKE_FACTOR:
                    spike = True

            if spike:
                # gather top 3 sample articles
                raw_samples = r.lrange(art_key, 0, 4)
                samples = []
                for s in raw_samples:
                    try:
                        samples.append(json.loads(s))
                    except:
                        pass
                publish_trending(kw, current, baseline, samples)

    except Exception as e:
        print("Aggregator error:", e)
