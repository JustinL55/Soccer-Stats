"""Shared HTTP + cache helpers for the soccer prediction-market pipeline."""
import json, time, threading, hashlib
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "cache"

KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA = "https://gamma-api.polymarket.com"
POLY_DATA = "https://data-api.polymarket.com/v2"
ESPN = "https://site.api.espn.com/apis/site/v2/sports/soccer"

_local = threading.local()

def session():
    s = getattr(_local, "s", None)
    if s is None:
        s = requests.Session()
        s.headers["User-Agent"] = "sport-markets-research/0.1"
        _local.s = s
    return s

class RateLimiter:
    """Simple thread-safe minimum-interval limiter."""
    def __init__(self, min_interval):
        self.min_interval = min_interval
        self.lock = threading.Lock()
        self.next_t = 0.0
    def wait(self):
        with self.lock:
            now = time.monotonic()
            t = max(now, self.next_t)
            self.next_t = t + self.min_interval
        if t > now:
            time.sleep(t - now)

def get_json(url, params=None, limiter=None, retries=8, timeout=60, log=None):
    """GET JSON with backoff on 429/5xx/network errors. Returns (status, data)."""
    last = None
    for attempt in range(retries):
        if limiter:
            limiter.wait()
        try:
            r = session().get(url, params=params, timeout=timeout)
        except requests.RequestException as e:
            last = (None, str(e))
            time.sleep(min(30, 1.5 * (2 ** attempt)))
            continue
        if r.status_code == 200:
            try:
                return 200, r.json()
            except ValueError:
                last = (200, "invalid json")
                time.sleep(1 + attempt)
                continue
        last = (r.status_code, r.text[:300])
        if r.status_code in (429, 500, 502, 503, 504):
            ra = r.headers.get("Retry-After")
            delay = float(ra) if ra and ra.replace(".", "", 1).isdigit() else min(60, 1.5 * (2 ** attempt))
            if log:
                log(f"HTTP {r.status_code} {r.url} retry in {delay:.1f}s")
            time.sleep(delay)
            continue
        return r.status_code, last[1]
    return last

def write_json_atomic(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False))
    tmp.replace(path)

def read_json(path):
    return json.loads(Path(path).read_text())
