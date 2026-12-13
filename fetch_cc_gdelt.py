#!/usr/bin/env python3
"""Common Crawl index + GDELT GKG sampled fetch for Media360 10M scaling.
Tier B (slug title, CC) / Tier B (slug title, GKG finance-filtered).
Real records only; dedup by SHA1(lower stripped URL); stop per-host on 403/429.
Staging: staging_cc_gdelt.db
"""
import hashlib, io, json, re, sqlite3, sys, time, urllib.parse, urllib.request, urllib.error, zipfile
from pathlib import Path
BASE = Path(__file__).parent
UA = {"User-Agent": "Media360/1.0 (research prototype; mailto:media360-research@example.org)"}
STATS = {"bytes": 0, "requests": 0, "fail": []}

def fetch(url, timeout=90):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        d = r.read(); STATS["bytes"] += len(d); STATS["requests"] += 1
        return d

def con():
    c = sqlite3.connect(BASE / "staging_cc_gdelt.db", timeout=60)
    c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA synchronous=NORMAL")
    c.execute("""CREATE TABLE IF NOT EXISTS entries(hash TEXT PRIMARY KEY, source_name TEXT,
        source_type TEXT, title TEXT, link TEXT, published TEXT, fetched_at TEXT,
        tier TEXT, relevance TEXT, snippet TEXT)""")
    c.execute("CREATE TABLE IF NOT EXISTS done(url TEXT PRIMARY KEY, n INTEGER, status TEXT)")
    c.commit(); return c

def h(link): return hashlib.sha1(link.strip().lower().encode()).hexdigest()

def insert(c, rows):
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    before = c.total_changes
    c.executemany("INSERT OR IGNORE INTO entries VALUES(?,?,?,?,?,?,?,?,?,?)",
                  [(h(r[3]), r[0], r[1], r[2][:500], r[3], r[4], now, r[5], r[6], r[7][:300]) for r in rows if r[2] and r[3] and r[4]])
    c.commit(); return c.total_changes - before

def title_from_url(url):
    path = urllib.parse.urlparse(url).path.rstrip("/")
    slug = urllib.parse.unquote(path.split("/")[-1])
    slug = re.sub(r"\.(html?|php|aspx?)$", "", slug)
    return slug.replace("-", " ").replace("_", " ").strip()

def article_like(url, title):
    if len(title) < 15: return False
    if re.fullmatch(r"[\d\s]+", title): return False
    bad = ["/category/", "/tag/", "/author/", "/page/", "/video/", "/photo", "/live", "/topic/", "/search", "/login", "/amp/"]
    return not any(b in url for b in bad)

CC_DOMAINS = [
    ("youm7.com", "egypt_finance_media"), ("almasryalyoum.com", "egypt_finance_media"),
    ("elbalad.news", "egypt_finance_media"), ("cairo24.com", "egypt_finance_media"),
    ("masrawy.com", "egypt_finance_media"), ("vetogate.com", "egypt_finance_media"),
    ("dostor.org", "egypt_finance_media"), ("elfagr.com", "egypt_finance_media"),
    ("shorouknews.com", "egypt_finance_media"), ("elwatannews.com", "egypt_finance_media"),
    ("ahram.org.eg", "egypt_finance_media"), ("albawaba.com", "arab_finance_media"),
    ("arabi21.com", "arab_finance_media"), ("skynewsarabia.com", "arab_finance_media"),
    ("alarabiya.net", "arab_finance_media"), ("cnbcarabia.com", "arab_finance_media"),
    ("aleqt.com", "arab_finance_media"), ("aawsat.com", "arab_finance_media"),
    ("independentarabia.com", "arab_finance_media"), ("aljazeera.net", "arab_finance_media"),
    ("zawya.com", "arab_finance_media"), ("amwalalghad.com", "egypt_finance_media"),
    ("invest-gate.me", "egypt_finance_media"), ("dailynewsegypt.com", "egypt_finance_media"),
    ("egyptindependent.com", "egypt_finance_media"), ("madamasr.com", "egypt_finance_media"),
    ("almalnews.com", "egypt_finance_media"), ("alborsaanews.com", "egypt_finance_media"),
    ("hapijournal.com", "egypt_finance_media"), ("mof.gov.eg", "egypt_official"),
    ("cbe.org.eg", "egypt_official"), ("egx.com.eg", "egypt_official"),
    ("eta.gov.eg", "egypt_official"), ("sis.gov.eg", "egypt_official"),
    ("cabinet.gov.eg", "egypt_official"), ("mped.gov.eg", "egypt_official"),
]
# crawl indexes spread over time (verified format CC-MAIN-YYYY-WW); collinfo fetched live to validate
PREFERRED_CRAWLS = ["CC-MAIN-2026-47","CC-MAIN-2026-30","CC-MAIN-2026-12","CC-MAIN-2025-47",
                    "CC-MAIN-2025-30","CC-MAIN-2025-13","CC-MAIN-2024-51","CC-MAIN-2024-30",
                    "CC-MAIN-2024-10","CC-MAIN-2023-50","CC-MAIN-2023-21","CC-MAIN-2022-40",
                    "CC-MAIN-2021-49","CC-MAIN-2020-50","CC-MAIN-2019-51","CC-MAIN-2018-51",
                    "CC-MAIN-2017-51","CC-MAIN-2016-50","CC-MAIN-2015-48","CC-MAIN-2014-52",
                    "CC-MAIN-2013-48"]

def run_cc(max_crawls=8, max_pages=25):
    c = con()
    try:
        coll = json.loads(fetch("https://index.commoncrawl.org/collinfo.json"))
        valid = {x["id"] for x in coll}
    except Exception as e:
        print("collinfo fail", e); valid = set(PREFERRED_CRAWLS)
    crawls = [x for x in PREFERRED_CRAWLS if x in valid][:max_crawls]
    print("crawls", crawls, flush=True)
    total_new = 0
    for crawl in crawls:
        for domain, rel in CC_DOMAINS:
            key = f"cc:{crawl}:{domain}"
            if c.execute("SELECT 1 FROM done WHERE url=?", (key,)).fetchone(): continue
            q = urllib.parse.quote(f"{domain}/*", safe="/*")
            base = f"https://index.commoncrawl.org/{crawl}-index?url={q}&output=json&collapse=urlkey&filter=status:200&filter=mime:text/html"
            try:
                meta = json.loads(fetch(base + "&showNumPages=true"))
                pages = min(int(meta.get("pages", 0)), max_pages)
            except Exception as e:
                STATS["fail"].append((key, str(e)[:100]))
                c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (key, 0, f"fail {e}"[:100])); c.commit()
                continue
            new = 0
            for p in range(pages):
                try:
                    data = fetch(base + f"&page={p}")
                except urllib.error.HTTPError as e:
                    STATS["fail"].append((key, f"page{p} HTTP {e.code}"))
                    if e.code in (403, 429): break
                    continue
                except Exception as e:
                    STATS["fail"].append((key, f"page{p} {e}"[:100])); continue
                rows = []
                for line in data.decode("utf-8", "ignore").splitlines():
                    try: rec = json.loads(line)
                    except Exception: continue
                    url = rec.get("url", ""); ts = rec.get("timestamp", "")
                    if not url or len(ts) < 8: continue
                    title = title_from_url(url)
                    if not article_like(url, title): continue
                    pub = f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}"
                    if pub < "2000-01-01": continue
                    rows.append((domain, "commoncrawl_index", title, url, pub, "B", rel, ""))
                new += insert(c, rows)
                time.sleep(0.3)
            total_new += new
            c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (key, new, "ok")); c.commit()
            print(key, "pages", pages, "new", new, "cum_new", total_new, "MB", round(STATS["bytes"]/1e6,1), flush=True)
    print("CC done new", total_new, STATS)
    return total_new

FIN_THEMES = ("ECON_", "TAX_", "WB_ECONOMY", "WB_FINANCE", "WB_TAX", "WB_BANKING", "WB_TRADE",
              "WB_DEBT", "WB_INFLATION", "WB_CURRENCY", "WB_STOCK", "WB_INVESTMENT", "MEDIA_",
              "WB_MEDIA", "RUMOR", "WB_GOVERNANCE")
def run_gdelt():
    """Sampled GKG files: 4/day on the 1st of each month 2020-2026, finance/media themes or Egypt."""
    c = con(); total_new = 0
    stamps = []
    for y in range(2020, 2027):
        for m in range(1, 13):
            if y == 2026 and m > 12: continue
            for hh in ("000000", "060000", "120000", "180000"):
                stamps.append(f"{y}{m:02d}01{hh}")
    for ts in stamps:
        key = f"gkg:{ts}"
        if c.execute("SELECT 1 FROM done WHERE url=?", (key,)).fetchone(): continue
        url = f"http://data.gdeltproject.org/gdeltv2/{ts}.gkg.csv.zip"
        try:
            data = fetch(url, timeout=60)
        except Exception as e:
            STATS["fail"].append((key, str(e)[:80]))
            c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (key, 0, f"fail {e}"[:80])); c.commit()
            continue
        try:
            z = zipfile.ZipFile(io.BytesIO(data)); raw = z.read(z.namelist()[0]).decode("utf-8", "ignore")
        except Exception as e:
            STATS["fail"].append((key, f"zip {e}"[:80])); continue
        rows = []
        for line in raw.splitlines():
            f = line.split("\t")
            if len(f) < 8: continue
            date, domain, docurl, themes = f[1], f[3], f[4], f[7]
            locations = f[9] if len(f) > 9 else ""
            orgs = f[13] if len(f) > 13 else ""
            egypt = "EG" in locations.split(";") or "Egypt" in locations or "مصر" in orgs
            fin = any(t in themes for t in FIN_THEMES)
            if not (fin or egypt): continue
            title = title_from_url(docurl)
            if not article_like(docurl, title): continue
            pub = f"{date[:4]}-{date[4:6]}-{date[6:8]}"
            rel = "egypt_finance_media" if egypt else "global_finance_media"
            rows.append((domain, "gdelt_gkg", title, docurl, pub, "B", rel, themes[:300]))
        new = insert(c, rows); total_new += new
        c.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (key, new, "ok")); c.commit()
        print(key, "rows_in", len(raw.splitlines()), "kept_new", new, "cum", total_new, "MB", round(STATS["bytes"]/1e6,1), flush=True)
        time.sleep(0.5)
    print("GDELT done new", total_new, STATS)
    return total_new

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "cc"
    if cmd == "cc":
        run_cc(max_crawls=int(sys.argv[2]) if len(sys.argv) > 2 else 8)
    elif cmd == "gdelt":
        run_gdelt()
    elif cmd == "stats":
        c = con()
        print(c.execute("SELECT source_type,tier,relevance,COUNT(*) FROM entries GROUP BY 1,2,3 ORDER BY 4 DESC").fetchall())
        print("total", c.execute("SELECT COUNT(*) FROM entries").fetchone())
