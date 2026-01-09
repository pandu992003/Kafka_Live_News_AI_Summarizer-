# # summarizer_worker.py
# import os
# import json
# from kafka_client import make_consumer
# from config import TRENDING_TOPIC, REDIS_URL, SUMMARY_TTL_SECONDS
# import redis
# from dotenv import load_dotenv
# load_dotenv()
# OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")

# r = redis.from_url(REDIS_URL)
# consumer = make_consumer(topic=TRENDING_TOPIC, group_id="summarizer-group", auto_offset_reset='latest')

# # optional OpenAI
# use_openai = False
# if OPENAI_API_KEY:
#     try:
#         import openai
#         openai.api_key = OPENAI_API_KEY
#         use_openai = True
#     except Exception:
#         use_openai = False

# print("Summarizer listening to", TRENDING_TOPIC, "openai:", use_openai)

# def one_line_summary_openai(keyword, sample_titles):
#     prompt = f"Write a concise one-line (2-12 words) summary explaining why the keyword '{keyword}' is trending based on these titles:\n\n"
#     for t in sample_titles:
#         prompt += f"- {t}\n"
#     prompt += "\nSummary:"
#     try:
#         resp = openai.Completion.create(model="text-davinci-003", prompt=prompt, max_tokens=20, temperature=0.2)
#         return resp.choices[0].text.strip()
#     except Exception as e:
#         print("OpenAI error:", e)
#         return None

# for msg in consumer:
#     try:
#         ev = msg.value
#         kw = ev.get("keyword")
#         samples = ev.get("sample_articles", [])
#         titles = [s.get("title","") for s in samples if s.get("title")]
#         summary = None
#         if use_openai and titles:
#             summary = one_line_summary_openai(kw, titles[:5])
#         if not summary:
#             # fallback: join 1-2 titles or simple phrase
#             if titles:
#                 summary = " / ".join(titles[:2])
#                 if len(summary) > 120:
#                     summary = summary[:117] + "..."
#             else:
#                 summary = f"Spike in mentions of {kw}"
#         # store in redis
#         r.set(f"summary:{kw}", summary, ex=SUMMARY_TTL_SECONDS)
#         r.set(f"last_trend:{kw}", json.dumps(ev), ex=SUMMARY_TTL_SECONDS)
#         print("Saved summary for", kw, "->", summary)
#     except Exception as e:
#         print("Summarizer error:", e)








# summarizer_worker.py
"""
Summarizer worker supporting:
 - OpenAI v1 client (OpenAI SDK >=1.0.0) if OPENAI_API_KEY is set
 - OpenRouter via HTTP if OPENROUTER_API_KEY or OPENROUTER_URL is set
 - fallback extractive summary if neither is available

Environment variables (examples):
 - OPENAI_API_KEY=sk-...
 - OPENAI_API_BASE=https://api.openai.com/v1           # optional for enterprise
 - OPENROUTER_API_KEY=or-...                            # optional for OpenRouter
 - OPENROUTER_URL=https://openrouter.ai/v1              # optional base URL
 - OPENROUTER_MODEL=gpt-oss-20b                         # model for OpenRouter
 - TRENDING_TOPIC, REDIS_URL, SUMMARY_TTL_SECONDS are read from config.py
"""

import os
import json
import time
import redis
from kafka_client import make_consumer
from config import TRENDING_TOPIC, REDIS_URL, SUMMARY_TTL_SECONDS
from dotenv import load_dotenv
load_dotenv()

# optional model providers
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
OPENAI_API_BASE = os.getenv("OPENAI_API_BASE")  # optional
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY")
OPENROUTER_URL = os.getenv("OPENROUTER_URL", "https://openrouter.ai/v1")
OPENROUTER_MODEL = os.getenv("OPENROUTER_MODEL", "gpt-oss-20b")

# Kafka consumer + redis
consumer = make_consumer(topic=TRENDING_TOPIC, group_id="summarizer-group", auto_offset_reset='latest')
r = redis.from_url(REDIS_URL)

# Try to initialize OpenAI v1 client if available
use_openai = False
openai_client = None
if OPENAI_API_KEY:
    try:
        from openai import OpenAI
        # If OPENAI_API_BASE is provided, the OpenAI client will pick it up via env or param
        if OPENAI_API_BASE:
            openai_client = OpenAI(api_key=OPENAI_API_KEY, api_base=OPENAI_API_BASE)
        else:
            openai_client = OpenAI(api_key=OPENAI_API_KEY)
        use_openai = True
        print("Using OpenAI v1 client")
    except Exception as e:
        print("OpenAI client init error (skipping OpenAI):", e)
        use_openai = False

# If OpenAI not available, check OpenRouter credentials
use_openrouter = False
if not use_openai and (OPENROUTER_API_KEY or OPENROUTER_URL):
    use_openrouter = True
    print("Using OpenRouter HTTP API:", OPENROUTER_URL, "model:", OPENROUTER_MODEL)

# Helper: safe fallback summarizer (extractive)
def fallback_summary(keyword, titles):
    if not titles:
        return f"Spike in mentions of {keyword}"
    joined = " / ".join(titles[:2])
    if len(joined) > 140:
        return joined[:137] + "..."
    return joined

# OpenAI v1 chat completion call
def one_line_summary_openai(keyword, titles):
    if not openai_client:
        return None
    prompt = f"Write a concise one-line (2-12 words) summary explaining why the keyword '{keyword}' is trending based on these titles:\n"
    for t in titles:
        prompt += f"- {t}\n"
    try:
        # Use chat completions (v1 style)
        resp = openai_client.chat.completions.create(
            model="gpt-4o-mini" if hasattr(openai_client, "chat") else "gpt-4o-mini",
            messages=[{"role": "user", "content": prompt}],
            max_tokens=40,
            temperature=0.2,
        )
        # resp.choices[0].message.content or similar depending on client
        text = resp.choices[0].message["content"].strip()
        return text
    except Exception as e:
        print("OpenAI error:", e)
        return None

# OpenRouter HTTP call (compatible with OpenAI-style endpoints)
import requests
def one_line_summary_openrouter(keyword, titles):
    # Build prompt
    if not titles:
        return None
    prompt = f"Write a concise one-line (2-12 words) summary explaining why the keyword '{keyword}' is trending based on these titles:\n"
    for t in titles:
        prompt += f"- {t}\n"
    try:
        url = OPENROUTER_URL.rstrip("/") + "/chat/completions"
        headers = {"Authorization": f"Bearer {OPENROUTER_API_KEY}"} if OPENROUTER_API_KEY else {}
        payload = {
            "model": OPENROUTER_MODEL,
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": 40,
            "temperature": 0.2,
        }
        resp = requests.post(url, json=payload, headers=headers, timeout=20)
        resp.raise_for_status()
        data = resp.json()
        # OpenRouter often returns OpenAI-style structure:
        # e.g. data["choices"][0]["message"]["content"]
        choice = data.get("choices", [{}])[0]
        msg = choice.get("message") or choice.get("text") or {}
        # handle either shape
        if isinstance(msg, dict) and "content" in msg:
            text = msg["content"].strip()
        elif isinstance(choice, dict) and "text" in choice:
            text = choice["text"].strip()
        else:
            # try other fallbacks
            text = str(data)[:200]
        return text
    except Exception as e:
        print("OpenRouter error:", e)
        return None

# Decide which provider function to call
def generate_summary(keyword, titles):
    # Try OpenAI client first
    if use_openai:
        try:
            s = one_line_summary_openai(keyword, titles)
            if s:
                return s
        except Exception as e:
            print("OpenAI summary failed:", e)
    # Then OpenRouter
    if use_openrouter:
        try:
            s = one_line_summary_openrouter(keyword, titles)
            if s:
                return s
        except Exception as e:
            print("OpenRouter summary failed:", e)
    # Fallback
    return fallback_summary(keyword, titles)

# Consumer loop
print("Summarizer listening to", TRENDING_TOPIC, "use_openai:", use_openai, "use_openrouter:", use_openrouter)
for msg in consumer:
    try:
        ev = msg.value
        kw = ev.get("keyword")
        samples = ev.get("sample_articles", [])
        titles = [s.get("title", "") for s in samples if s.get("title")]
        summary = None
        if titles:
            summary = generate_summary(kw, titles[:5])
        if not summary:
            summary = fallback_summary(kw, titles)
        # store in Redis
        try:
            r.set(f"summary:{kw}", summary, ex=SUMMARY_TTL_SECONDS)
            r.set(f"last_trend:{kw}", json.dumps(ev), ex=SUMMARY_TTL_SECONDS)
            print("Saved summary for", kw, "->", summary)
        except Exception as e:
            print("Redis store error:", e)
    except Exception as e:
        print("Summarizer error:", e)
