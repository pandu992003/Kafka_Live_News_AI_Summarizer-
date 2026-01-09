# streamlit_app.py
import streamlit as st
import redis
import json
from config import REDIS_URL, TOP_K
from datetime import datetime, timedelta
from utils import safe_text

st.set_page_config(page_title="Trending Topics", layout="wide")
st.title("Trending Topics + Summaries")

# safe redis connect
try:
    r = redis.from_url(REDIS_URL, socket_connect_timeout=2)
    r.ping()
    redis_ok = True
except Exception as e:
    r = None
    redis_ok = False
    last_redis_error = str(e)

if not redis_ok:
    st.error(
        f"Cannot connect to Redis at {REDIS_URL}. Start Redis (e.g. `docker run -p 6379:6379 redis:7`) "
        f"or set REDIS_URL environment variable. Error: {last_redis_error}"
    )
    st.stop()

col1, col2 = st.columns([2,1])

refresh = st.sidebar.slider("Refresh every (sec)", 5, 60, 10)
st.sidebar.markdown("Data source: Kafka → Redis (aggregator & summarizer)")

# safe aggregator for counts
def aggregate_counts():
    keys = r.keys("counts:*")
    counts = {}
    for k in keys:
        try:
            # redis returns bytes on Windows; decode if needed
            if isinstance(k, bytes):
                k_str = k.decode()
            else:
                k_str = str(k)
            parts = k_str.split(":")
            # counts:{kw}:{minute}
            if len(parts) < 3:
                continue
            kw = parts[1]
            val = int(r.get(k) or 0)
            counts[kw] = counts.get(kw, 0) + val
        except Exception:
            continue
    return counts

# main content
counts = aggregate_counts()
sorted_kws = sorted(counts.items(), key=lambda x: x[1], reverse=True)[:TOP_K]

with col1:
    st.header("Top keywords (approx recent count)")
    if not sorted_kws:
        st.write("No keywords yet. Wait for the aggregator to collect articles.")
    for kw, score in sorted_kws:
        st.markdown(f"### {kw} — approx {score}")
        summary = r.get(f"summary:{kw}")
        if summary:
            s = summary.decode() if isinstance(summary, bytes) else summary
            st.write("**Summary:**", safe_text(s))
        last_trend = r.get(f"last_trend:{kw}")
        if last_trend:
            try:
                ev = json.loads(last_trend)
                if 'sample_articles' in ev and ev['sample_articles']:
                    st.write("**Recent samples:**")
                    for s in ev['sample_articles']:
                        title = s.get('title') or ''
                        url = s.get('url')
                        if url:
                            st.markdown(f"- [{safe_text(title)}]({safe_text(url)})")
                        else:
                            st.markdown(f"- {safe_text(title)}")
            except Exception:
                pass

with col2:
    st.header("Latest raw KW activity (sample)")
    # show latest minute keys
    minutes_shown = 5
    now = datetime.utcnow()
    minute_keys = []
    for i in range(minutes_shown):
        m = now.strftime("%Y%m%d%H%M")
        minute_keys.append(m)
        now = now - timedelta(minutes=1)

    latest_minute = minute_keys[0]
    keys = r.keys(f"counts:*:{latest_minute}")
    if not keys:
        st.write("No activity in the latest minute.")
    else:
        for k in keys:
            try:
                if isinstance(k, bytes):
                    k_str = k.decode()
                else:
                    k_str = str(k)
                parts = k_str.split(":")
                kw = parts[1]
                val = int(r.get(k) or 0)
                st.write(f"- {kw}: {val}")
            except:
                continue

# Autorefresh: try using streamlit-autorefresh if available, else use meta-refresh
try:
    from streamlit_autorefresh import st_autorefresh
    st_autorefresh(interval=refresh * 1000, limit=None, key="freq")
except Exception:
    # fallback: simple meta-refresh HTML (works across Streamlit versions)
    from streamlit.components.v1 import html as st_html
    st_html(f'<meta http-equiv="refresh" content="{refresh}">', height=0)
