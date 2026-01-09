# config.py
import os
from dotenv import load_dotenv
load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
INPUT_TOPIC = os.getenv("KAFKA_TOPIC", "rss.raw")
TRENDING_TOPIC = os.getenv("TRENDING_TOPIC", "trending.topics")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# parameters
WINDOW_MINUTES = int(os.getenv("WINDOW_MINUTES", "10"))
SPIKE_FACTOR = float(os.getenv("SPIKE_FACTOR", "3.0"))
TOP_K = int(os.getenv("TOP_K", "10"))
ARTICLES_PER_KEYWORD = int(os.getenv("ARTICLES_PER_KEYWORD", "50"))
SUMMARY_TTL_SECONDS = int(os.getenv("SUMMARY_TTL_SECONDS", "3600"))  # 1 hour
