#!/usr/bin/env python3
"""Bulk Tier-A research metadata via Crossref cursor pagination, year slices.
Paced ~1 req/1.2s, backoff on 429. Relevance labeled honestly:
query slices = research_finance_media; no-query year slices = research_general.
Staging: staging_bulk10m.db ; resumable checkpoints in done table (cursor per slice).
"""
import hashlib, json, re, sqlite3, sys, time, urllib.parse, urllib.request, urllib.error
from pathlib import Path
BASE = Path(__file__).parent
UA = {"User-Agent": "Media360/1.0 (research prototype; mailto:media360-research@example.org)"}
STATS = {"bytes": 0, "requests": 0, "429": 0}

def con():
    c = sqlite3.connect(BASE / "staging_bulk10m.db", timeout=60)
    c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA synchronous=NORMAL")
    c.execute("""CREATE TABLE IF NOT EXISTS entries(hash TEXT PRIMARY KEY, source_name TEXT,
        source_type TEXT, title TEXT, link TEXT, published TEXT, fetched_at TEXT,
        tier TEXT, relevance TEXT, snippet TEXT)""")
    c.execute("CREATE TABLE IF NOT EXISTS done(url TEXT PRIMARY KEY, n INTEGER, status TEXT)")
    c.commit(); return c

def h(link): return hashlib.sha1(link.strip().lower().encode()).hexdigest()

def fetch_json(url):
    for attempt in range(6):
        req = urllib.request.Request(url, headers=UA)
        try:
            with urllib.request.urlopen(req, timeout=90) as r:
                d = r.read(); STATS["bytes"] += len(d); STATS["requests"] += 1
                return json.loads(d)
        except urllib.error.HTTPError as e:
            if e.code == 429:
                STATS["429"] += 1
                wait = 20 * (attempt + 1)
                print("429 backoff", wait, flush=True); time.sleep(wait); continue
            raise
        except Exception:
            time.sleep(5 * (attempt + 1))
    raise RuntimeError("fetch failed after retries")

def insert(c, rows):
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    before = c.total_changes
    c.executemany("INSERT OR IGNORE INTO entries VALUES(?,?,?,?,?,?,?,?,?,?)",
                  [(h(r[3]), r[0], r[1], r[2][:500], r[3], r[4], now, r[5], r[6], r[7][:300]) for r in rows if r[2] and r[3] and r[4]])
    c.commit(); return c.total_changes - before

def pub_date(item):
    for k in ("published", "published-print", "published-online", "issued"):
        dp = (item.get(k) or {}).get("date-parts") or []
        if dp and dp[0] and dp[0][0]:
            y = dp[0][0]; m = dp[0][1] if len(dp[0]) > 1 and dp[0][1] else 1
            d = dp[0][2] if len(dp[0]) > 2 and dp[0][2] else 1
            if 2000 <= y <= 2026:
                return f"{y:04d}-{int(m):02d}-{int(d):02d}"
    return None

def run_slice(c, slice_id, query, year, relevance, max_pages):
    row = c.execute("SELECT n,status FROM done WHERE url=?", (slice_id,)).fetchone()
    pages_done, cursor = (row[0], row[1]) if row else (0, "*")
    if cursor == "DONE" or pages_done >= max_pages:
        return 0
    total_new = 0
    for p in range(pages_done, max_pages):
        params = {
            "rows": 1000, "cursor": cursor, "mailto": "media360-research@example.org",
            "select": "DOI,title,published,container-title,URL",
            "filter": f"type:journal-article,from-pub-date:{year}-01-01,until-pub-date:{year}-12-31",
        }
        if query: params["query"] = query
        url = "https://api.crossref.org/works?" + urllib.parse.urlencode(params)
        try:
            m = fetch_json(url)["message"]
        except Exception as e:
            print(slice_id, "fail", e, flush=True); break
        items = m.get("items", [])
        rows = []
        for it in items:
            title = (it.get("title") or [""])[0].strip()
            link = it.get("URL") or ("https://doi.org/" + it["DOI"] if it.get("DOI") else "")
            pub = pub_date(it)
            if len(title) < 15 or not link or not pub: continue
            src = (it.get("container-title") or ["Crossref"])[0]
            rows.append((src, "crossref_research", title, link, pub, "A", relevance, ""))
        total_new += insert(c, rows)
        cursor = m.get("next-cursor") or "DONE"
        if not items: cursor = "DONE"
        c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (slice_id, p + 1, cursor)); c.commit()
        if cursor == "DONE": break
        time.sleep(1.2)
    print(slice_id, "new", total_new, "MB", round(STATS["bytes"]/1e6,1), "429s", STATS["429"], flush=True)
    return total_new

if __name__ == "__main__":
    # args: mode target_pages_per_year
    mode = sys.argv[1] if len(sys.argv) > 1 else "general"
    pages = int(sys.argv[2]) if len(sys.argv) > 2 else 200
    c = con(); t0 = time.time(); grand = 0
    if mode == "general":
        from concurrent.futures import ThreadPoolExecutor, as_completed
        years = list(range(2026, 1999, -1))
        def work(year):
            cc = con()
            n = run_slice(cc, f"crossref:general:{year}", None, year, "research_general", pages)
            cc.close(); return year, n
        with ThreadPoolExecutor(3) as ex:
            for fut in as_completed([ex.submit(work, y) for y in years]):
                year, n = fut.result(); grand += n
                print("year done", year, n, "cum_new", grand, "elapsed_min", round((time.time()-t0)/60,1), flush=True)
    print("DONE grand_new", grand, STATS, "min", round((time.time()-t0)/60,1))
