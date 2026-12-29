import json, collections, re, unicodedata
from difflib import SequenceMatcher
MON={m:i for i,m in enumerate(["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"],1)}
def kdate(t):
    m=re.search(r"-(\d{2})([A-Z]{3})(\d{2})", t)
    return f"20{m.group(1)}-{MON[m.group(2)]:02d}-{m.group(3)}"
STOP={"fc","afc","cf","sk","fk","sc","ac","as","ssc","club","the","de","kv","cs","if","bk","cd","ud","sd","calcio","1907","09","04","1899","1900"}
def norm(s):
    s=unicodedata.normalize("NFKD", s or "")
    s="".join(c for c in s if not unicodedata.combining(c)).lower()
    s=s.replace("ø","o").replace("ß","ss").replace("&"," and ")
    s=re.sub(r"[^a-z0-9 ]+"," ", s)
    toks=[t for t in s.split() if t not in STOP]
    return " ".join(toks)
def sim(a,b):
    a,b=norm(a),norm(b)
    if not a or not b: return 0
    r=SequenceMatcher(None,a,b).ratio()
    ta,tb=set(a.split()),set(b.split())
    j=len(ta&tb)/len(ta|tb)
    cont=len(ta&tb)/min(len(ta),len(tb))
    return max(r, j, 0.9*cont if cont==1 else 0.5*cont)

def split_title(t, sep):
    parts=t.split(sep)
    return (parts[0].strip(), parts[1].strip()) if len(parts)==2 else (t, "")

for lg,name,ks in [("eng.1","epl","KXEPLGAME"),("uefa.champions","ucl","KXUCLGAME")]:
    espn=[e for e in json.load(open(f"cache/discovery/espn_{lg}_2025.json")) if e["status"]["type"].get("completed")]
    poly=json.load(open(f"cache/discovery/poly_{name}_keyset.json"))
    base=[e for e in poly if re.match(rf"^{name}-[a-z0-9]+-[a-z0-9]+-\d{{4}}-\d{{2}}-\d{{2}}$", e.get("slug",""))]
    kal=json.load(open(f"cache/discovery/kalshi_{ks}.json"))
    res=collections.Counter()
    for e in sorted(espn, key=lambda e:e["date"]):
        c=e["competitions"][0]["competitors"]
        H=[t for t in c if t["homeAway"]=="home"][0]; A=[t for t in c if t["homeAway"]=="away"][0]
        home, away = H["team"]["displayName"], A["team"]["displayName"]
        hnames=[H["team"].get(k) for k in ("displayName","shortDisplayName","name","location") if H["team"].get(k)]
        anames=[A["team"].get(k) for k in ("displayName","shortDisplayName","name","location") if A["team"].get(k)]
        d=e["date"][:10]
        out=[]
        for src, items, gett, getd in [
            ("poly", base, lambda p: split_title(p["title"], " vs. "), lambda p: (p.get("startTime") or p["slug"][-10:])[:10]),
            ("kalshi", kal, lambda k: split_title(re.sub(r":.*$","",k["title"]), " vs "), lambda k: kdate(k["event_ticker"]))]:
            scored=[]
            for it in items:
                dd=getd(it)
                if abs((__import__("datetime").date.fromisoformat(dd)-__import__("datetime").date.fromisoformat(d)).days)>1: continue
                th,ta=gett(it)
                s_same=max(sim(x,th) for x in hnames)+max(sim(x,ta) for x in anames)
                s_swap=max(sim(x,ta) for x in hnames)+max(sim(x,th) for x in anames)
                scored.append((max(s_same,s_swap), s_same>=s_swap, it, th, ta, dd))
            scored.sort(key=lambda z:-z[0])
            if not scored:
                out.append((src,None)); res[src+"_none"]+=1; continue
            best=scored[0]
            second=scored[1][0] if len(scored)>1 else 0
            ident = best[2]["slug"] if src=="poly" else best[2]["event_ticker"]
            flag = "ok" if best[0]>=1.3 and best[0]-second>=0.25 else "weak"
            res[src+"_"+flag]+=1
            if flag!="ok" or not best[1]:
                out.append((src, flag, round(best[0],2), round(second,2), "same" if best[1] else "SWAP", ident, best[3], best[4], [(round(s[0],2), s[2].get("slug") or s[2]["event_ticker"]) for s in scored[1:3]]))
        if out:
            print(name, d, home, "v", away, out)
    print("=====", name, dict(res))

print("\n######## verification")
import datetime
for lg,name,ks in [("eng.1","epl","KXEPLGAME"),("uefa.champions","ucl","KXUCLGAME")]:
    espn=[e for e in json.load(open(f"cache/discovery/espn_{lg}_2025.json")) if e["status"]["type"].get("completed")]
    poly=json.load(open(f"cache/discovery/poly_{name}_keyset.json"))
    base=[e for e in poly if re.match(rf"^{name}-[a-z0-9]+-[a-z0-9]+-\d{{4}}-\d{{2}}-\d{{2}}$", e.get("slug",""))]
    kal=json.load(open(f"cache/discovery/kalshi_{ks}.json"))
    usedp=collections.Counter(); usedk=collections.Counter()
    score_mis=[]; time_mis=[]; orient=[]
    for e in espn:
        c=e["competitions"][0]["competitors"]
        H=[t for t in c if t["homeAway"]=="home"][0]; A=[t for t in c if t["homeAway"]=="away"][0]
        d=e["date"][:10]
        best={}
        for src, items, gett, getd in [
            ("poly", base, lambda p: split_title(p["title"], " vs. "), lambda p: (p.get("startTime") or p["slug"][-10:])[:10]),
            ("kalshi", kal, lambda k: split_title(re.sub(r":.*$","",k["title"]), " vs "), lambda k: kdate(k["event_ticker"]))]:
            scored=[]
            for it in items:
                dd=getd(it)
                if abs((datetime.date.fromisoformat(dd)-datetime.date.fromisoformat(d)).days)>1: continue
                th,ta=gett(it)
                hn=[H["team"].get(k) for k in ("displayName","shortDisplayName","name") if H["team"].get(k)]
                an=[A["team"].get(k) for k in ("displayName","shortDisplayName","name") if A["team"].get(k)]
                s_same=max(sim(x,th) for x in hn)+max(sim(x,ta) for x in an)
                s_swap=max(sim(x,ta) for x in hn)+max(sim(x,th) for x in an)
                scored.append((max(s_same,s_swap), s_same>=s_swap, it))
            scored.sort(key=lambda z:-z[0])
            best[src]=scored[0]
        p=best["poly"][2]; k=best["kalshi"][2]
        usedp[p["slug"]]+=1; usedk[k["event_ticker"]]+=1
        if not best["poly"][1] or not best["kalshi"][1]: orient.append((e["name"], p["title"], k["title"]))
        ps=p.get("score")
        es=f'{H["score"]}-{A["score"]}'
        if ps!=es: score_mis.append((e["date"], e["name"], es, ps, p["slug"]))
        if p.get("startTime") and datetime.datetime.fromisoformat(p["startTime"].replace("Z","+00:00"))!=datetime.datetime.fromisoformat(e["date"].replace("Z","+00:00")):
            time_mis.append((e["date"], p.get("startTime"), e["name"], p["slug"]))
    print(name, "dup poly", [x for x in usedp.items() if x[1]>1], "dup kalshi", [x for x in usedk.items() if x[1]>1])
    print(" orientation issues", orient)
    print(" score mismatches", len(score_mis)); [print("   ",m) for m in score_mis[:20]]
    print(" kickoff mismatches", len(time_mis)); [print("   ",m) for m in time_mis[:20]]
    # margins
