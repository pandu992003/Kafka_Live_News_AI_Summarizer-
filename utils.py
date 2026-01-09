# utils.py
import re
import html
from collections import Counter

# expanded stopword + artifact list
STOPWORDS = set([
    'the','and','is','in','to','of','a','for','on','with','as','by','that','at','from','it',
    'an','this','has','have','be','are','was','were','will','would','can','could','said','says',
    # common html artifacts / tokens we don't want
    'nbsp', 'href', 'http', 'https', 'www', 'com', 'font', 'style', 'div', 'span'
])

# token regex: letters only, min length 3
WORD_RE = re.compile(r"[a-zA-Z]{3,}")

def normalize_text(text: str) -> str:
    """Unescape HTML entities and replace common artifacts with spaces."""
    if not text:
        return ""
    # unescape HTML entities like &nbsp;
    text = html.unescape(text)
    # replace common punctuation with spaces
    text = re.sub(r"[^\w\s]", " ", text)
    # collapse multiple spaces
    text = re.sub(r"\s+", " ", text)
    return text.strip()

def extract_keywords(text: str, top_n: int = 5):
    """
    Return top_n keywords after cleaning.
    Keeps only alphabetic tokens length >= 3 and filters STOPWORDS.
    """
    if not text:
        return []
    text = normalize_text(text).lower()
    words = WORD_RE.findall(text)
    # filter stopwords and short tokens
    words = [w for w in words if w not in STOPWORDS]
    counts = Counter(words)
    return [w for w,_ in counts.most_common(top_n)]

def safe_text(x):
    """Convert any field into safe string."""
    if not x:
        return ""
    if isinstance(x, list):
        return " ".join(map(str, x))
    return str(x)
