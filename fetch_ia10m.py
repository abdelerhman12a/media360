#!/usr/bin/env python3
"""Bulk Tier-A text metadata via Internet Archive scrape API, year slices.
Real titles/dates/identifiers. Relevance labeled: finance/media keywords in
title -> research_finance_media, else general_text. Quality filter: title
length>=20, valid date 2000-2026, identifier present. Paced, backoff on errors.
Staging: staging_bulk10m.db (shared with Crossref bulk rows already present).
"""
import hashlib, json, sqlite3, sys, time, urllib.parse, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
BASE = Path(__file__).parent
UA = {"User-Agent": "Media360/1.0 (research prototype; mailto:media360-research@example.org)"}
FIN = ["finance","econom","bank","tax","media","journal","egypt","business","market","trade",
       "money","budget","debt","inflation","currency","investment","مالي","اقتصاد","بنك","ضريب","مصر","إعلام","تجارة"]

def con():
    c = sqlite3.connect(BASE / "staging_bulk10m.db", timeout=120)
    c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA wal_autocheckpoint=2000"); c.execute("PRAGMA journal_size_limit=268435456")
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
            with urllib.request.urlopen(req, timeout=120) as r:
                d = r.read(); return json.loads(d), len(d)
        except urllib.error.HTTPError as e:
            if e.code in (429, 503, 507):
                wait = 30 * (attempt + 1); print("IA", e.code, "backoff", wait, flush=True); time.sleep(wait); continue
            raise
        except Exception:
            time.sleep(10 * (attempt + 1))
    raise RuntimeError("IA fetch failed")

def insert(c, rows):
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    before = c.total_changes
    c.executemany("INSERT OR IGNORE INTO entries VALUES(?,?,?,?,?,?,?,?,?,?)",
                  [(h(r[3]), r[0], r[1], r[2][:500], r[3], r[4], now, r[5], r[6], r[7][:300]) for r in rows if r[2] and r[3] and r[4]])
    c.commit(); return c.total_changes - before

def run_year(year, max_pages):
    c = con(); slice_id = f"ia:texts:{year}"
    row = c.execute("SELECT n,status FROM done WHERE url=?", (slice_id,)).fetchone()
    pages_done, cursor = (row[0], row[1]) if row else (0, "")
    if cursor == "DONE" or pages_done >= max_pages:
        c.close(); return year, 0, 0
    q = urllib.parse.quote(f"mediatype:texts AND date:[{year} TO {year}] AND language:(eng OR ara)")
    total_new = 0; total_bytes = 0
    for p in range(pages_done, max_pages):
        url = (f"https://archive.org/services/search/v1/scrape?q={q}&count=10000"
               f"&fields=identifier,title,date,creator,collection,language")
        if cursor: url += "&cursor=" + urllib.parse.quote(cursor)
        try:
            j, nbytes = fetch_json(url)
        except Exception as e:
            print(slice_id, "fail", e, flush=True); break
        total_bytes += nbytes
        items = j.get("items", [])
        rows = []
        for it in items:
            _t = it.get("title") or ""
            if isinstance(_t, list): _t = _t[0] if _t else ""
            title = str(_t).strip()
            ident = it.get("identifier") or ""
            date = (it.get("date") or "")[:10]
            if len(title) < 20 or not ident or len(date) != 10 or date < "2000-01-01": continue
            coll = it.get("collection") or []
            src = coll[0] if coll else "Internet Archive"
            low = title.lower()
            rel = "research_finance_media" if any(k in low for k in FIN) else "general_text"
            creator = it.get("creator") or ""
            if isinstance(creator, list): creator = "; ".join(creator)
            rows.append((f"IA:{src}", "ia_texts", title, f"https://archive.org/details/{ident}",
                         date, "A", rel, str(creator)[:300]))
        total_new += insert(c, rows)
        cursor = j.get("cursor") or "DONE"
        if not items: cursor = "DONE"
        c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (slice_id, p + 1, cursor)); c.commit()
        print(slice_id, "page", p + 1, "items", len(items), "new_cum", total_new,
              "MB", round(total_bytes/1e6, 1), flush=True)
        if cursor == "DONE": break
        time.sleep(1.0)
    c.close(); return year, total_new, total_bytes

if __name__ == "__main__":
    pages = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    workers = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    t0 = time.time(); grand = 0; gbytes = 0
    years = list(range(2026, 1999, -1))
    with ThreadPoolExecutor(workers) as ex:
        for fut in as_completed([ex.submit(run_year, y, pages) for y in years]):
            year, n, b = fut.result(); grand += n; gbytes += b
            print("YEAR DONE", year, n, "cum", grand, "GB", round(gbytes/1e9, 2),
                  "min", round((time.time()-t0)/60, 1), flush=True)
    print("DONE grand", grand, "GB", round(gbytes/1e9, 2), "min", round((time.time()-t0)/60, 1))
