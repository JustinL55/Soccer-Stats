import requests, json, time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import collections

ROOT = Path(__file__).resolve().parents[1]
S = requests.Session()
C = ROOT / "cache" / "espn_summary"


def fetch(job):
    lg, eid = job
    p = C / f"{eid}.json"
    if p.exists():
        return "cached"
    for i in range(6):
        try:
            r = S.get(
                f"https://site.api.espn.com/apis/site/v2/sports/soccer/{lg}/summary",
                params={"event": eid},
                timeout=60,
            )
            if r.status_code == 200:
                p.write_text(r.text)
                return "ok"
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(2 * (i + 1))
                continue
            return f"http{r.status_code}"
        except Exception:
            time.sleep(2 * (i + 1))
    return "fail"


def main():
    C.mkdir(parents=True, exist_ok=True)
    jobs = []
    for lg, f in [("eng.1", "espn_eng.1.json"), ("uefa.champions", "espn_uefa.champions.json")]:
        for e in json.load(open(ROOT / "cache" / "discovery" / f)):
            if e["status"]["type"].get("completed"):
                jobs.append((lg, e["id"]))
    with ThreadPoolExecutor(6) as ex:
        res = list(ex.map(fetch, jobs))
    print(len(jobs), collections.Counter(res))


if __name__ == "__main__":
    main()
