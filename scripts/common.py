import requests, json, time, hashlib
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "probe_results" / "raw"
S = requests.Session()

def get(url, params=None, name=None, cache=True):
    RAW.mkdir(parents=True, exist_ok=True)
    (ROOT / "probe_results").mkdir(parents=True, exist_ok=True)
    req = requests.Request("GET", url, params=params).prepare()
    key = hashlib.sha256(req.url.encode()).hexdigest()[:12]
    path = RAW / (f"{name or 'response'}_{key}.json")
    if cache and path.exists():
        return json.loads(path.read_text())["data"]
    t = time.time()
    try:
        r = S.get(url, params=params, timeout=40)
        try:
            data = r.json()
        except Exception:
            data = {"_text": r.text[:2000]}
        headers = {k: v for k, v in r.headers.items() if any(x in k.lower() for x in ["rate", "limit", "retry", "cache", "age", "date", "content-type"])}
        rec = {"url": r.url, "status": r.status_code, "fetched_at_utc": datetime.now(timezone.utc).isoformat(), "elapsed_s": round(time.time()-t, 3), "headers": headers, "data": data}
    except Exception as e:
        rec = {"url": req.url, "status": None, "error": str(e), "fetched_at_utc": datetime.now(timezone.utc).isoformat(), "headers": {}, "data": None}
    path.write_text(json.dumps(rec, indent=2))
    with open(ROOT / "probe_results" / "requests.jsonl", "a") as f:
        f.write(json.dumps({k: v for k, v in rec.items() if k != "data"}) + "\n")
    print("HTTP", rec["status"], rec["url"], {k:v for k,v in rec["headers"].items() if any(x in k.lower() for x in ["rate","limit","retry"])})
    return rec["data"]

def short(x, n=2500):
    s = json.dumps(x, indent=2, ensure_ascii=False, default=str)
    print(s[:n])
