#!/usr/bin/env python3
"""Tier-A research/text metadata harvest for Media360 corpus scaling.

Sources: Crossref, Semantic Scholar bulk, EuropePMC, Internet Archive.
Real fetched records only; dedup by SHA1(lowercased stripped URL);
staging DB only (staging_research10m.db); resumable via `done` checkpoints.

Crossref method note (measured 2026-12-13): cursor pagination destroys
relevance ordering -- query="social media" top score 15.89 without cursor
vs ~4.3 on cursor page 1, title keyword hit-rate 1% in first 1000.
So Crossref uses year-sliced offset pagination (rows=1000, relevance sort
preserved within each year slice), per-query/year caps, a score/keyword
drift stop, and a title/container/abstract keyword relevance filter.
Egypt query additionally requires egypt/cairo/nile in title/container/abstract.

Polite pacing: Crossref 3 concurrent (its x-concurrency-limit=3,
x-rate-limit 3/s, mailto polite pool); IA 2 concurrent; EuropePMC 1;
Semantic Scholar 1 with 3s spacing and long backoff/stop on 429.
No keys, no signups, spend nothing.
"""
import argparse, hashlib, html, json, os, queue, re, sqlite3, sys, threading, time
import urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "staging_research10m.db")
LOG = os.path.join(BASE, "fetch_research10m.log")
UA = {"User-Agent": "Media360Research/1.0 (mailto:media360@example.org)"}
MAILTO = "media360@example.org"
DEADLINE = None
START = time.time()

stats_lock = threading.Lock()
STATS = {}  # source -> dict(fetched, kept, bytes, pages, errors, r429)
def bump(src, **kw):
    with stats_lock:
        s = STATS.setdefault(src, dict(fetched=0, kept=0, bytes=0, pages=0, errors=0, r429=0))
        for k, v in kw.items():
            s[k] = s.get(k, 0) + v

log_lock = threading.Lock()
def log(msg):
    line = f"[{datetime.now(timezone.utc).isoformat()}] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def sha1_url(url):
    return hashlib.sha1(url.lower().strip().encode("utf-8")).hexdigest()

TAG_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")
def clean_snippet(text, limit=300):
    if not text:
        return ""
    t = html.unescape(TAG_RE.sub(" ", str(text)))
    return WS_RE.sub(" ", t).strip()[:limit]

# Broad domain stems for relevance filter (title+container+abstract).
DOMAIN_STEMS = [
    "financ", "econom", "business", "market", "bank", "tax", "fiscal", "monet",
    "trade", "investment", "media", "communicat", "journal", "egypt", "management",
    "marketing", "advertis", "accounting", "insurance", "budget", "revenue", "debt",
    "inflation", "employment", "labour", "labor", "industr", "enterprise",
    "entrepreneur", "corporate", "consumer", "currency", "capital", "asset",
    "stock", "bond", "credit", "loan", "pension", "welfare", "governance",
    "public policy", "public finance", "public health", "news", "press",
    "broadcast", "television", "radio", "digital", "social", "price", "growth",
    "development", "policy", "government", "firm", "organization", "organisation",
    "leadership", "strategy", "innovation", "technology adoption", "internet",
    "online", "facebook", "twitter", "instagram", "youtube", "tiktok",
]
def domain_hit(text):
    t = text.lower()
    return any(s in t for s in DOMAIN_STEMS)

EGYPT_RE = re.compile(r"egypt|cairo|nile", re.I)

# ---------------- DB writer (single thread) ----------------
write_q = queue.Queue(maxsize=200)
inserted_total = [0]
def writer_thread():
    con = sqlite3.connect(DB, timeout=120)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("""CREATE TABLE IF NOT EXISTS entries(
        hash TEXT PRIMARY KEY, source_name TEXT, source_type TEXT, title TEXT,
        link TEXT, published TEXT, fetched_at TEXT, tier TEXT, relevance TEXT,
        snippet TEXT)""")
    con.execute("""CREATE TABLE IF NOT EXISTS done(
        url TEXT PRIMARY KEY, n INTEGER, status TEXT)""")
    con.commit()
    while True:
        item = write_q.get()
        if item is None:
            break
        rows, done_key, n, status = item
        try:
            if rows:
                cur = con.executemany(
                    "INSERT OR IGNORE INTO entries VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
                inserted_total[0] += max(cur.rowcount, 0)
            if done_key:
                con.execute("INSERT OR REPLACE INTO done VALUES (?,?,?)",
                            (done_key, n, status))
            con.commit()
        except Exception as e:
            log(f"WRITER ERROR {done_key}: {e}")
            try: con.rollback()
            except Exception: pass
        write_q.task_done()
    con.close()

def submit(rows, done_key, n, status="done"):
    write_q.put((rows, done_key, n, status))

def load_done():
    if not os.path.exists(DB):
        return {}
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        rows = con.execute("SELECT url,n,status FROM done").fetchall()
    except sqlite3.Error:
        rows = []
    con.close()
    return {u: (n, s) for u, n, s in rows}

DONE = {}

def make_row(source_name, source_type, title, link, published, relevance, snippet=""):
    title = WS_RE.sub(" ", str(title or "")).strip()
    link = str(link or "").strip()
    if not title or not link or not published:
        return None
    return (sha1_url(link), (source_name or "")[:200], source_type, title[:1000],
            link, str(published)[:10], now_iso(), "A", relevance,
            clean_snippet(snippet))

# ---------------- HTTP ----------------
class RateLimited(Exception):
    pass

def http_get_json(url, src, timeout=60):
    req = urllib.request.Request(url, headers=UA)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            b = r.read()
    except urllib.error.HTTPError as e:
        bump(src, errors=1, r429=1 if e.code == 429 else 0)
        if e.code == 429:
            raise RateLimited(url)
        raise
    bump(src, bytes=len(b))
    return json.loads(b.decode("utf-8", "replace"))

def past_deadline():
    return DEADLINE is not None and time.time() > DEADLINE

def sleep_capped(sec):
    if DEADLINE is not None:
        sec = min(sec, max(0, DEADLINE - time.time()))
    if sec > 0:
        time.sleep(sec)

# ---------------- Crossref ----------------
CROSSREF_MAIN = [  # (query, cap per year)
    ("finance", 10000), ("economics", 7000), ("business management", 7000),
    ("media communication", 7000), ("banking", 10000), ("public finance", 6000),
    ("financial markets", 7000), ("social media", 7000), ("journalism", 10000),
    ("taxation", 10000), ("egypt economy", 6000),
]
CROSSREF_SUB = [  # clearly in-domain subtopics, lower cap
    "investment", "marketing", "trade", "inflation", "monetary policy",
    "fiscal policy", "advertising", "communication", "entrepreneurship",
    "accounting", "insurance", "stock market", "economic development",
    "public policy", "digital media", "news media", "corporate governance",
    "consumer behavior", "health economics", "labor economics",
]
CROSSREF_SUB_CAP = 3000

def crossref_slice(query, year, cap):
    """One query/year slice; pages sequential, relevance-sorted."""
    relevance = "research_egypt" if "egypt" in query else "research_finance_media"
    offset = 0
    while offset < cap and not past_deadline():
        key = f"crossref|{query}|{year}|offset={offset}"
        if key in DONE and DONE[key][1] == "done":
            offset += 1000
            continue
        params = {
            "query": query,
            "filter": f"type:journal-article,from-pub-date:{year}-01-01,until-pub-date:{year}-12-31",
            "rows": 1000, "offset": offset,
            "select": "DOI,title,published,container-title,URL,abstract,score",
            "mailto": MAILTO,
        }
        url = "https://api.crossref.org/works?" + urllib.parse.urlencode(params)
        data = None
        for attempt, backoff in enumerate([0, 10, 25, 60, 120]):
            if backoff:
                sleep_capped(backoff)
            if past_deadline():
                return
            try:
                data = http_get_json(url, "crossref")
                break
            except RateLimited:
                log(f"crossref 429 {query} {year} off={offset} attempt={attempt}")
            except Exception as e:
                log(f"crossref error {query} {year} off={offset} attempt={attempt}: {e}")
        if data is None:
            log(f"crossref giving up slice {query} {year} off={offset} (resumable)")
            return
        msg = data.get("message", {})
        items = msg.get("items", [])
        total = msg.get("total-results", 0)
        rows, kw_hits = [], 0
        for it in items:
            title = (it.get("title") or [""])[0]
            container = (it.get("container-title") or [""])[0]
            abstract = it.get("abstract") or ""
            hay = f"{title} {container} {abstract[:500]}"
            hit = domain_hit(hay)
            if hit:
                kw_hits += 1
            if "egypt" in query and not EGYPT_RE.search(hay):
                continue
            if not hit and (it.get("score") or 0) < 9:
                continue
            doi = (it.get("DOI") or "").strip()
            if not doi:
                continue
            parts = ((it.get("published") or {}).get("date-parts") or [[None]])[0]
            if not parts or not parts[0] or not (2000 <= int(parts[0]) <= 2026):
                continue
            published = "-".join(f"{int(p):02d}" if i else str(int(p))
                                 for i, p in enumerate(parts[:3]) if p)
            r = make_row(container or "Crossref", "crossref_research", title,
                         f"https://doi.org/{doi.lower()}", published,
                         relevance, abstract)
            if r:
                rows.append(r)
        bump("crossref", fetched=len(items), kept=len(rows), pages=1)
        submit(rows, key, len(rows), "done")
        DONE[key] = (len(rows), "done")
        score_last = items[-1].get("score") if items else None
        kw_rate = kw_hits / len(items) if items else 0
        if offset == 0 or offset % 3000 == 0:
            log(f"crossref {query!r} {year} off={offset} total={total} "
                f"fetched={len(items)} kept={len(rows)} kw={kw_rate:.2f} score_last={score_last}")
        offset += 1000
        if len(items) < 1000 or offset >= total:
            break
        # Drift stop: low relevance score tail + low keyword rate.
        if score_last is not None and score_last < 6.0 and kw_rate < 0.30:
            log(f"crossref DRIFT STOP {query!r} {year} off={offset} "
                f"score_last={score_last:.2f} kw={kw_rate:.2f}")
            break
        time.sleep(0.3)

def crossref_worker(slice_q):
    while not past_deadline():
        try:
            job = slice_q.get_nowait()
        except queue.Empty:
            return
        try:
            crossref_slice(*job)
        except Exception as e:
            log(f"crossref worker error {job}: {e}")
        slice_q.task_done()

def run_crossref():
    slice_q = queue.Queue()
    for year in range(2026, 1999, -1):
        for query, cap in CROSSREF_MAIN:
            slice_q.put((query, year, cap))
    for year in range(2026, 1999, -1):
        for query in CROSSREF_SUB:
            slice_q.put((query, year, CROSSREF_SUB_CAP))
    # Advertised x-concurrency-limit=3; 429s occur on shared IP, retried.
    threads = [threading.Thread(target=crossref_worker, args=(slice_q,), daemon=True)
               for _ in range(3)]
    for t in threads: t.start()
    for t in threads: t.join()
    log("crossref source finished")

# ---------------- Semantic Scholar bulk ----------------
S2_QUERIES = [
    ("+finance", 120000), ("+economics", 120000), ("+banking", 60000),
    ("+social +media", 120000), ("+journalism", 40000), ("+taxation", 40000),
    ("+egypt", 60000), ("+marketing", 80000), ("+investment", 80000),
    ("+financial +markets", 80000), ("+media +communication", 80000),
    ("+business +management", 80000), ("+public +finance", 60000),
]

def run_s2():
    for query, cap in S2_QUERIES:
        if past_deadline():
            break
        relevance = "research_egypt" if "egypt" in query else "research_finance_media"
        # Resume from highest checkpointed page for this query.
        page, token = 0, None
        for k, (n, status) in DONE.items():
            m = re.match(rf"s2\|{re.escape(query)}\|page=(\d+)$", k)
            if m and status.startswith("done:"):
                p = int(m.group(1))
                if p >= page:
                    page, token = p + 1, status[5:]
        if token == "":
            log(f"s2 {query!r} already exhausted; skipping")
            continue
        fetched_q = page * 1000
        log(f"s2 start {query!r} resume page={page} cap={cap}")
        while fetched_q < cap and not past_deadline():
            params = {"query": query,
                      "fields": "title,year,venue,externalIds,publicationDate,abstract",
                      "year": "2000-2026"}
            if token:
                params["token"] = token
            url = ("https://api.semanticscholar.org/graph/v1/paper/search/bulk?"
                   + urllib.parse.urlencode(params))
            data, backoff = None, 45
            for attempt in range(7):
                try:
                    data = http_get_json(url, "s2")
                    break
                except RateLimited:
                    log(f"s2 429 {query!r} page={page} attempt={attempt}; sleep {backoff}s")
                    sleep_capped(backoff)
                    if past_deadline():
                        break
                    backoff = min(backoff * 2, 300)
                except Exception as e:
                    log(f"s2 error {query!r} page={page}: {e}; sleep 30s")
                    sleep_capped(30)
            if data is None:
                log(f"s2 ABANDON query {query!r} at page={page} (persistent 429/errors)")
                break
            items = data.get("data") or []
            next_token = data.get("token") or ""
            rows = []
            for it in items:
                title = it.get("title") or ""
                venue = it.get("venue") or ""
                abstract = it.get("abstract") or ""
                hay = f"{title} {venue} {abstract[:500]}"
                if "egypt" in query and not EGYPT_RE.search(hay):
                    continue
                if not domain_hit(hay):
                    continue
                doi = ((it.get("externalIds") or {}).get("DOI") or "").strip()
                pid = it.get("paperId") or ""
                link = (f"https://doi.org/{doi.lower()}" if doi else
                        f"https://www.semanticscholar.org/paper/{pid}" if pid else "")
                published = it.get("publicationDate") or (
                    str(it["year"]) if it.get("year") else "")
                if published:
                    try:
                        if not (2000 <= int(str(published)[:4]) <= 2026):
                            continue
                    except ValueError:
                        continue
                r = make_row(venue or "Semantic Scholar", "s2_research", title,
                             link, published, relevance, abstract)
                if r:
                    rows.append(r)
            key = f"s2|{query}|page={page}"
            bump("s2", fetched=len(items), kept=len(rows), pages=1)
            submit(rows, key, len(rows), f"done:{next_token}")
            DONE[key] = (len(rows), f"done:{next_token}")
            if page % 10 == 0:
                log(f"s2 {query!r} page={page} total={data.get('total')} "
                    f"fetched={len(items)} kept={len(rows)}")
            page += 1
            fetched_q += len(items)
            token = next_token
            if not items or not next_token:
                break
            time.sleep(3)
    log("s2 source finished")

# ---------------- EuropePMC ----------------
EPMC_QUERIES = [
    ('TITLE:"social media" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 30000),
    ('TITLE:"health economics" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 20000),
    ('ABSTRACT:"health economics" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 30000),
    ('TITLE:"public finance" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 5000),
    ('ABSTRACT:"public finance" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 20000),
    ('TITLE:"journalism" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 20000),
    ('TITLE:"media literacy" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 20000),
    ('TITLE:"financial literacy" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 20000),
    ('TITLE:"health financing" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 20000),
    ('TITLE:"egypt" AND (ABSTRACT:"economy" OR ABSTRACT:"finance" OR ABSTRACT:"media") '
     'AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 20000),
    ('ABSTRACT:"social media" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 40000),
    ('TITLE:"health communication" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 30000),
    ('ABSTRACT:"media literacy" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 30000),
    ('ABSTRACT:"financial literacy" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 30000),
    ('TITLE:"economic evaluation" AND FIRST_PDATE:[2000-01-01 TO 2026-12-31]', 30000),
]

def run_epmc():
    for query, cap in EPMC_QUERIES:
        if past_deadline():
            break
        relevance = "research_egypt" if "egypt" in query else "research_finance_media"
        page, cursor = 0, "*"
        for k, (n, status) in DONE.items():
            m = re.match(rf"epmc\|{re.escape(query)}\|page=(\d+)$", k)
            if m and status.startswith("done:"):
                p = int(m.group(1))
                if p >= page:
                    page, cursor = p + 1, status[5:]
        if cursor == "":
            log(f"epmc {query[:40]!r} already exhausted; skipping")
            continue
        fetched_q = page * 1000
        log(f"epmc start {query[:60]!r} resume page={page} cap={cap}")
        while fetched_q < cap and not past_deadline():
            params = {"query": query, "format": "json", "pageSize": 1000,
                      "resultType": "lite", "cursorMark": cursor}
            url = ("https://www.ebi.ac.uk/europepmc/webservices/rest/search?"
                   + urllib.parse.urlencode(params))
            data = None
            for attempt, backoff in enumerate([0, 30, 60, 120]):
                if backoff:
                    sleep_capped(backoff)
                if past_deadline():
                    break
                try:
                    data = http_get_json(url, "epmc", timeout=90)
                    break
                except Exception as e:
                    log(f"epmc error {query[:40]!r} page={page} attempt={attempt}: {e}")
            if data is None:
                log(f"epmc giving up query {query[:40]!r} page={page} (resumable)")
                break
            items = (data.get("resultList") or {}).get("result") or []
            next_cursor = data.get("nextCursorMark") or ""
            rows = []
            for it in items:
                title = it.get("title") or ""
                doi = (it.get("doi") or "").strip()
                src, iid = it.get("source") or "", it.get("id") or ""
                link = (f"https://doi.org/{doi.lower()}" if doi else
                        f"https://europepmc.org/article/{src}/{iid}" if src and iid else "")
                published = it.get("firstPublicationDate") or (
                    str(it["pubYear"]) if it.get("pubYear") else "")
                if published:
                    try:
                        if not (2000 <= int(str(published)[:4]) <= 2026):
                            continue
                    except ValueError:
                        continue
                r = make_row(it.get("journalTitle") or "EuropePMC",
                             "europepmc_research", title, link, published,
                             relevance, it.get("abstractText") or "")
                if r:
                    rows.append(r)
            key = f"epmc|{query}|page={page}"
            bump("epmc", fetched=len(items), kept=len(rows), pages=1)
            submit(rows, key, len(rows), f"done:{next_cursor}")
            DONE[key] = (len(rows), f"done:{next_cursor}")
            log(f"epmc {query[:40]!r} page={page} hitCount={data.get('hitCount')} "
                f"fetched={len(items)} kept={len(rows)}")
            page += 1
            fetched_q += len(items)
            if not items or not next_cursor or next_cursor == cursor:
                break
            cursor = next_cursor
            time.sleep(1)
    log("epmc source finished")

# ---------------- Internet Archive ----------------
# Scrape API cursor paging (advancedsearch deep paging returns 507;
# January month-slices also capture all year-only-dated items).
# Scope: mediatype:texts only, title OR subject terms, 2000-2026.
IA_QUERY = ("(title:(finance OR economics OR economy OR business OR media OR "
            "banking OR journalism OR egypt OR marketing OR taxation OR "
            "communication) OR subject:(finance OR economics OR business OR "
            "banking OR journalism OR egypt OR marketing OR taxation)) "
            "AND date:[2000 TO 2026] AND mediatype:texts")

def run_ia():
    page, cursor = 0, None
    for k, (n, status) in DONE.items():
        m = re.match(r"ia\|scrape\|page=(\d+)$", k)
        if m and status.startswith("done:"):
            p = int(m.group(1))
            if p >= page:
                page, cursor = p + 1, status[5:]
    if cursor == "":
        log("ia scrape already exhausted; skipping")
        return
    log(f"ia scrape start resume page={page}")
    while not past_deadline():
        params = {"q": IA_QUERY,
                  "fields": "identifier,title,date,creator,collection",
                  "count": 10000}
        if cursor:
            params["cursor"] = cursor
        url = ("https://archive.org/services/search/v1/scrape?"
               + urllib.parse.urlencode(params))
        data = None
        for attempt, backoff in enumerate([0, 15, 45, 90]):
            if backoff:
                sleep_capped(backoff)
            if past_deadline():
                break
            try:
                data = http_get_json(url, "ia", timeout=60)
                break
            except Exception as e:
                log(f"ia error page={page} attempt={attempt}: {e}")
        if data is None:
            log(f"ia giving up at page={page} (resumable)")
            break
        docs = data.get("items") or []
        next_cursor = data.get("cursor") or ""
        rows = []
        for d in docs:
            ident = d.get("identifier") or ""
            if isinstance(ident, list):
                ident = ident[0] if ident else ""
            title = d.get("title") or ""
            if isinstance(title, list):
                title = " ".join(str(x) for x in title)
            date = str(d.get("date") or "")[:10]
            if not ident or not title or len(date) < 4:
                continue
            try:
                if not (2000 <= int(date[:4]) <= 2026):
                    continue
            except ValueError:
                continue
            coll = d.get("collection") or []
            if isinstance(coll, str):
                coll = [coll]
            creator = d.get("creator") or ""
            if isinstance(creator, list):
                creator = "; ".join(str(c) for c in creator)
            relevance = ("research_egypt" if EGYPT_RE.search(title)
                         else "research_finance_media")
            r = make_row(coll[0] if coll else "Internet Archive", "ia_texts",
                         title, f"https://archive.org/details/{ident}", date,
                         relevance,
                         f"{creator} | {', '.join(coll[:3])}" if creator or coll else "")
            if r:
                rows.append(r)
        key = f"ia|scrape|page={page}"
        bump("ia", fetched=len(docs), kept=len(rows), pages=1)
        submit(rows, key, len(rows), f"done:{next_cursor}")
        DONE[key] = (len(rows), f"done:{next_cursor}")
        log(f"ia scrape page={page} total={data.get('total')} "
            f"fetched={len(docs)} kept={len(rows)}")
        page += 1
        cursor = next_cursor
        if not docs or not next_cursor:
            break
        time.sleep(1)
    log("ia source finished")

# ---------------- main ----------------
def reporter(stop_evt):
    while not stop_evt.wait(60):
        with stats_lock:
            snap = {k: dict(v) for k, v in STATS.items()}
        log(f"PROGRESS elapsed={int(time.time()-START)}s inserted_new~{inserted_total[0]} "
            + " ".join(f"{k}:fetched={v['fetched']},kept={v['kept']},MB={v['bytes']/1e6:.0f},"
                       f"pages={v['pages']},429={v['r429']}" for k, v in snap.items()))

def main():
    global DEADLINE, DONE
    ap = argparse.ArgumentParser()
    ap.add_argument("--sources", default="crossref,s2,epmc,ia")
    ap.add_argument("--time-budget", type=int, default=5400, help="seconds")
    args = ap.parse_args()
    DEADLINE = time.time() + args.time_budget
    DONE = load_done()
    log(f"START sources={args.sources} budget={args.time_budget}s "
        f"existing checkpoints={len(DONE)}")
    wt = threading.Thread(target=writer_thread, daemon=True)
    wt.start()
    stop_evt = threading.Event()
    rt = threading.Thread(target=reporter, args=(stop_evt,), daemon=True)
    rt.start()
    runners = {"crossref": run_crossref, "s2": run_s2, "epmc": run_epmc, "ia": run_ia}
    threads = []
    for src in args.sources.split(","):
        src = src.strip()
        if src in runners:
            t = threading.Thread(target=runners[src], daemon=True, name=src)
            t.start()
            threads.append(t)
    for t in threads:
        t.join()
    write_q.join()
    stop_evt.set()
    with stats_lock:
        snap = {k: dict(v) for k, v in STATS.items()}
    log(f"FINISH elapsed={int(time.time()-START)}s inserted_new~{inserted_total[0]} "
        + json.dumps(snap))
    write_q.put(None)

if __name__ == "__main__":
    main()
