#!/usr/bin/env python3
"""Scale Media360 corpus to 500k+ real, dated, sourced, deduplicated entries.

Sources (public, no keys): news sitemap archives (metadata: title-from-slug,
URL, date), Google News RSS query expansion, GDELT DOC API (paced >=5.5s),
Wayback CDX official snapshots. Each ingestor writes its own staging DB;
`merge` dedups into media360.db `corpus` table + FTS5 index.
No synthetic rows are counted. Titles from sitemap slugs may be truncated
by the outlet's URL scheme — disclosed in CORPUS_500K.md.
"""
import hashlib, json, re, sqlite3, sys, time, urllib.parse, urllib.request, urllib.error
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

BASE = Path(__file__).parent
UA = {"User-Agent": "Mozilla/5.0 (Media360 research prototype; public metadata only)"}
NS = {"sm": "http://www.sitemaps.org/schemas/sitemap/0.9"}

def fetch(url, timeout=30):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read(), r.status

def staging(name):
    con = sqlite3.connect(BASE / f"staging_{name}.db", timeout=60)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("""CREATE TABLE IF NOT EXISTS entries(
        hash TEXT PRIMARY KEY, source_name TEXT, source_type TEXT,
        title TEXT, link TEXT, published TEXT, fetched_at TEXT)""")
    con.execute("CREATE TABLE IF NOT EXISTS done(url TEXT PRIMARY KEY, n INTEGER, status TEXT)")
    con.commit()
    return con

def h(link):
    return hashlib.sha1(link.strip().lower().encode()).hexdigest()

def insert(con, rows):
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    con.executemany("INSERT OR IGNORE INTO entries VALUES(?,?,?,?,?,?,?)",
                    [(h(r[3]), r[0], r[1], r[2][:500], r[3], r[4], now) for r in rows if r[2] and r[3]])
    con.commit()

def title_from_url(url):
    path = urllib.parse.urlparse(url).path.rstrip("/")
    slug = urllib.parse.unquote(path.split("/")[-1])
    slug = re.sub(r"\.(html?|php)$", "", slug)
    title = slug.replace("-", " ").replace("_", " ").strip()
    return title

def date_from_url(url):
    m = re.search(r"/(20\d\d)/(\d{1,2})/(\d{1,2})/", url)
    if m:
        return f"{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    m = re.search(r"/(20\d\d)(\d\d)(\d\d)[-/]", url)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    return None

# ---------------- sitemaps ----------------
SITEMAP_SITES = [
    # name, index url, cap sub-sitemaps, keyword filter (None = all article-like)
    ("أموال الغد", "https://amwalalghad.com/sitemap.xml", 600, None),
    ("CNBC عربية", "https://www.cnbcarabia.com/sitemap.xml", 200, None),
    ("الاقتصادية", "https://www.aleqt.com/sitemap.xml", 100, None),
    ("Invest-Gate", "https://www.invest-gate.me/sitemap.xml", 200, None),
    ("Zawya", "https://www.zawya.com/sitemap.xml", 200, None),
    ("الشرق الأوسط", "https://aawsat.com/sitemap.xml", 300, None),
    ("اندبندنت عربية", "https://www.independentarabia.com/sitemap.xml", 60, None),
    ("RT عربي", "https://arabic.rt.com/sitemap.xml", 23, "fin"),
    ("الجزيرة", "https://www.aljazeera.net/sitemap.xml", 400, "fin"),
]
FIN_KW = ["اقتصاد", "مالي", "ضريب", "بنك", "جنيه", "دولار", "تضخم", "بورص", "استثمار",
          "تجارة", "نفط", "أسعار", "ميزانية", "دين", "قرض", "فائدة", "عملة", "ذهب",
          "عقار", "شركات", "أرباح", "خسائر", "صادرات", "واردات", "جمارك", "معاش",
          "رواتب", "أجور", "دعم", "محروقات", "كهرباء", "غاز", "قمح", "سياحة"]

def parse_sitemap(data):
    """Return (sub_sitemap_urls, [(loc,lastmod),...])"""
    root = ET.fromstring(data)
    subs, urls = [], []
    for sm in root.findall("sm:sitemap", NS):
        loc = sm.findtext("sm:loc", default="", namespaces=NS)
        if loc: subs.append(loc.strip())
    for u in root.findall("sm:url", NS):
        loc = u.findtext("sm:loc", default="", namespaces=NS)
        lm = u.findtext("sm:lastmod", default="", namespaces=NS)
        if loc: urls.append((loc.strip(), (lm or "").strip()))
    return subs, urls

def article_like(url, title):
    if len(title) < 12: return False
    if re.fullmatch(r"[\d\s]+", title): return False
    bad = ["/category/", "/tag/", "/author/", "/page/", "/video/", "/photo", "/live", "/topic/"]
    return not any(b in url for b in bad)

def crawl_site(con, name, index_url, cap, kwfilter, stats):
    try:
        data, _ = fetch(index_url)
        stats["bytes"] += len(data)
    except Exception as e:
        stats["fail"].append((name, index_url, str(e)[:100])); return
    try:
        subs, urls = parse_sitemap(data)
    except Exception as e:
        stats["fail"].append((name, index_url, f"parse {e}"[:100])); return
    # prefer post/article sitemaps
    subs = [s for s in subs if not any(x in s for x in ("category", "tag", "author", "page-sitemap", "video", "news-sitemap"))] or subs
    todo = subs[:cap]
    def handle(urls_batch):
        rows = []
        for loc, lm in urls_batch:
            title = title_from_url(loc)
            if not article_like(loc, title): continue
            if kwfilter == "fin" and not any(k in title for k in FIN_KW): continue
            pub = date_from_url(loc) or (lm[:10] if lm else None)
            if not pub: continue
            rows.append((name, "sitemap_archive", title, loc, pub))
        return rows
    total = 0
    if urls:
        r = handle(urls); insert(con, r); total += len(r)
    for i, sub in enumerate(todo):
        if con.execute("SELECT 1 FROM done WHERE url=?", (sub,)).fetchone():
            continue
        try:
            data, _ = fetch(sub); stats["bytes"] += len(data)
            _, u2 = parse_sitemap(data)
            rows = handle(u2)
            insert(con, rows); total += len(rows)
            con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (sub, len(rows), "ok")); con.commit()
        except urllib.error.HTTPError as e:
            con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (sub, 0, f"http{e.code}")); con.commit()
            if e.code in (403, 429):
                stats["fail"].append((name, sub, f"http{e.code} stop-site")); break
        except Exception as e:
            con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (sub, 0, str(e)[:80])); con.commit()
        time.sleep(0.15)
    stats["sites"][name] = total
    print(f"[sitemap] {name}: {total} rows (subs={len(todo)})", flush=True)

def run_sitemaps():
    con = staging("sitemaps")
    stats = {"bytes": 0, "fail": [], "sites": {}}
    t0 = time.time()
    for name, url, cap, kw in SITEMAP_SITES:
        crawl_site(con, name, url, cap, kw, stats)
    n = con.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
    print(json.dumps({"staging": "sitemaps", "unique": n, "bytes": stats["bytes"],
                      "sites": stats["sites"], "fail": stats["fail"][:20],
                      "secs": round(time.time()-t0, 1)}, ensure_ascii=False))

# ---------------- Google News RSS ----------------
GNEWS_QUERIES = ["وزارة المالية مصر", "ضريبة القيمة المضافة مصر", "الضرائب مصر", "الجمارك مصر",
    "البنك المركزي المصري", "سعر الدولار مصر", "الجنيه المصري", "التضخم مصر", "أسعار الفائدة مصر",
    "البورصة المصرية", "الموازنة العامة مصر", "الدين العام مصر", "صندوق النقد مصر", "الدعم مصر",
    "أسعار البنزين مصر", "أسعار الكهرباء مصر", "المعاشات مصر", "الأجور مصر", "الاستثمار مصر",
    "الصادرات المصرية", "الواردات مصر", "قناة السويس إيرادات", "السياحة مصر إيرادات",
    "تحويلات المصريين", "الاحتياطي النقدي مصر", "أذون الخزانة مصر", "السندات مصر",
    "الطروحات الحكومية مصر", "الخصخصة مصر", "العاصمة الإدارية اقتصاد", "العقارات مصر أسعار",
    "الذهب مصر أسعار", "القمح مصر استيراد", "الغاز الطبيعي مصر", "البترول مصر",
    "الشركات الناشئة مصر", "التجارة الإلكترونية مصر", "الشمول المالي مصر", "المدفوعات الرقمية مصر",
    "الفاتورة الإلكترونية مصر", "الإيصال الإلكتروني", "التيسيرات الضريبية", "ضريبة الدخل مصر",
    "ضريبة العقارات مصر", "التصالح في مخالفات البناء", "التموين مصر", "بطاقات التموين",
    "رغيف الخبز مصر سعر", "السكر مصر أسعار", "الزيت مصر أسعار", "الأرز مصر أسعار",
    "اللحوم مصر أسعار", "الدواجن مصر أسعار", "السيارات مصر أسعار", "الحديد مصر أسعار",
    "الأسمنت مصر أسعار", "النقل مصر تذاكر أسعار", "المترو مصر تذاكر", "الكهرباء فواتير مصر",
    "الغاز منازل مصر فواتير", "المياه مصر فواتير", "الإنترنت مصر أسعار", "المحمول مصر أسعار",
    "البنوك مصر قروض", "التمويل العقاري مصر", "المشروعات الصغيرة مصر تمويل",
    "الزراعة مصر اقتصاد", "الصناعة مصر اقتصاد", "المنطقة الاقتصادية قناة السويس",
    "الاستثمار الأجنبي مصر", "التصنيف الائتماني مصر", "الناتج المحلي مصر", "النمو الاقتصادي مصر",
    "البطالة مصر", "الفقر مصر إحصاء", "الجهاز المركزي للتعبئة العامة والإحصاء",
    "شائعات اقتصادية مصر", "نفي شائعة مصر وزارة", "المركز الإعلامي مجلس الوزراء شائعات"]

def run_gnews():
    con = staging("gnews")
    stats = {"bytes": 0, "fail": [], "queries": 0}
    t0 = time.time()
    slices = ["", " when:7d", " when:30d", " when:90d", " when:365d"]
    jobs = [(q, s) for q in GNEWS_QUERIES for s in slices]
    for q, s in jobs:
        url = "https://news.google.com/rss/search?q=" + urllib.parse.quote(q + s) + "&hl=ar&gl=EG&ceid=EG:ar"
        if con.execute("SELECT 1 FROM done WHERE url=?", (url,)).fetchone():
            continue
        try:
            data, _ = fetch(url); stats["bytes"] += len(data); stats["queries"] += 1
            root = ET.fromstring(data)
            rows = []
            for item in root.iter("item"):
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "").strip()
                pub = (item.findtext("pubDate") or "").strip()
                src = item.find("source")
                sname = src.text.strip() if src is not None and src.text else "Google News"
                # RFC822 -> ISO date
                m = re.search(r"(\d{1,2}) (\w{3}) (\d{4})", pub)
                months = {m_: i+1 for i, m_ in enumerate(
                    ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"])}
                iso = f"{m.group(3)}-{months.get(m.group(2),1):02d}-{int(m.group(1)):02d}" if m else None
                if title and link and iso:
                    rows.append((sname, "google_news_rss", title, link, iso))
            insert(con, rows)
            con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (url, len(rows), "ok")); con.commit()
        except urllib.error.HTTPError as e:
            stats["fail"].append((q+s, e.code))
            if e.code == 429:
                print("gnews 429 stop", flush=True); break
        except Exception as e:
            stats["fail"].append((q+s, str(e)[:80]))
        time.sleep(0.7)
    n = con.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
    print(json.dumps({"staging": "gnews", "unique": n, "bytes": stats["bytes"],
                      "queries": stats["queries"], "fail": stats["fail"][:10],
                      "secs": round(time.time()-t0, 1)}, ensure_ascii=False))

# ---------------- GDELT DOC API (paced) ----------------
def run_gdelt():
    con = staging("gdelt")
    queries = ['"Egypt" finance ministry', '"Egypt" tax', '"Egypt" inflation OR currency',
               'مصر وزارة المالية', 'مصر ضرائب', 'مصر تضخم OR جنيه']
    stats = {"bytes": 0, "fail": [], "req": 0}
    t0 = time.time()
    # quarterly slices 2023Q1..2026Q4
    slices = []
    for y in (2023, 2024, 2025, 2026):
        for qm in (1, 4, 7, 10):
            slices.append((f"{y}{qm:02d}01000000", f"{y}{qm+2:02d}28235959"))
    for q in queries:
        for start, end in slices:
            url = ("https://api.gdeltproject.org/api/v2/doc/doc?query=" + urllib.parse.quote(q)
                   + f"&mode=artlist&maxrecords=250&format=json&startdatetime={start}&enddatetime={end}")
            if con.execute("SELECT 1 FROM done WHERE url=?", (url,)).fetchone():
                continue
            try:
                data, _ = fetch(url, timeout=40); stats["bytes"] += len(data); stats["req"] += 1
                arts = json.loads(data).get("articles", [])
                rows = []
                for a in arts:
                    sd = a.get("seendate", "")
                    iso = f"{sd[:4]}-{sd[4:6]}-{sd[6:8]}" if len(sd) >= 8 else None
                    if a.get("title") and a.get("url") and iso:
                        rows.append((a.get("domain", "GDELT"), "gdelt_doc", a["title"], a["url"], iso))
                insert(con, rows)
                con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (url, len(rows), "ok")); con.commit()
            except urllib.error.HTTPError as e:
                stats["fail"].append((q, start, e.code))
                if e.code == 429:
                    time.sleep(30)
            except Exception as e:
                stats["fail"].append((q, start, str(e)[:80]))
            time.sleep(5.5)
    n = con.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
    print(json.dumps({"staging": "gdelt", "unique": n, "bytes": stats["bytes"],
                      "req": stats["req"], "fail": stats["fail"][:10],
                      "secs": round(time.time()-t0, 1)}, ensure_ascii=False))

# ---------------- Wayback official snapshots ----------------
def run_wayback():
    con = staging("wayback")
    domains = ["mof.gov.eg", "cbe.org.eg", "egx.com.eg", "cab.gov.eg", "mped.gov.eg", "eta.gov.eg"]
    stats = {"bytes": 0, "fail": [], "domains": {}}
    t0 = time.time()
    for d in domains:
        url = (f"http://web.archive.org/cdx/search/cdx?url={d}/*&output=json"
               "&fl=timestamp,original,statuscode,mimetype&filter=statuscode:200"
               "&filter=mimetype:text/html&collapse=urlkey&limit=60000")
        if con.execute("SELECT 1 FROM done WHERE url=?", (url,)).fetchone():
            continue
        try:
            data, _ = fetch(url, timeout=120); stats["bytes"] += len(data)
            arr = json.loads(data)
            rows = []
            for ts, orig, *_ in arr[1:]:
                title = title_from_url(orig)
                if len(title) < 8: continue
                iso = f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}"
                rows.append((d, "wayback_official_snapshot", title, orig, iso))
            insert(con, rows)
            stats["domains"][d] = len(rows)
            con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (url, len(rows), "ok")); con.commit()
        except Exception as e:
            stats["fail"].append((d, str(e)[:100]))
        time.sleep(1.0)
    n = con.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
    print(json.dumps({"staging": "wayback", "unique": n, "bytes": stats["bytes"],
                      "domains": stats["domains"], "fail": stats["fail"],
                      "secs": round(time.time()-t0, 1)}, ensure_ascii=False))

# ---------------- merge + stats + search ----------------
def merge():
    con = sqlite3.connect(BASE / "media360.db", timeout=120)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("""CREATE TABLE IF NOT EXISTS corpus(
        hash TEXT PRIMARY KEY, source_name TEXT, source_type TEXT,
        title TEXT, link TEXT, published TEXT, fetched_at TEXT)""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_corpus_pub ON corpus(published)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_corpus_src ON corpus(source_name)")
    before = con.execute("SELECT COUNT(*) FROM corpus").fetchone()[0]
    # migrate existing live items
    con.execute("""INSERT OR IGNORE INTO corpus
        SELECT hash, source_name, 'rss_live', title, link, substr(published,1,10), fetched_at
        FROM items WHERE title IS NOT NULL AND link IS NOT NULL""")
    report = {}
    for name in ("sitemaps", "gnews", "gdelt", "wayback"):
        p = BASE / f"staging_{name}.db"
        if not p.exists(): continue
        con.execute(f"ATTACH '{p}' AS st")
        cur = con.execute("INSERT OR IGNORE INTO corpus SELECT * FROM st.entries")
        report[name] = cur.rowcount
        con.commit(); con.execute("DETACH st")
    con.execute("DELETE FROM corpus WHERE published IS NULL OR substr(published,6,2)>'12' OR substr(published,6,2)<'01' OR substr(published,9,2)>'31' OR published>'2026-12-31' OR published<'1990-01-01'")
    con.execute("DROP TABLE IF EXISTS corpus_fts")
    con.execute("CREATE VIRTUAL TABLE corpus_fts USING fts5(title, content='corpus', content_rowid='rowid')")
    con.execute("INSERT INTO corpus_fts(rowid, title) SELECT rowid, title FROM corpus")
    con.commit()
    total = con.execute("SELECT COUNT(*) FROM corpus").fetchone()[0]
    print(json.dumps({"before": before, "added": report, "total_unique": total}, ensure_ascii=False))
    stats(con)

def stats(con=None):
    con = con or sqlite3.connect(BASE / "media360.db")
    total = con.execute("SELECT COUNT(*) FROM corpus").fetchone()[0]
    print(f"TOTAL unique entries: {total:,}")
    print("by source_type:")
    for r in con.execute("SELECT source_type, COUNT(*) FROM corpus GROUP BY 1 ORDER BY 2 DESC"):
        print(f"  {r[0]}: {r[1]:,}")
    print("by source (top 15):")
    for r in con.execute("SELECT source_name, COUNT(*) FROM corpus GROUP BY 1 ORDER BY 2 DESC LIMIT 15"):
        print(f"  {r[0]}: {r[1]:,}")
    print("date range:", con.execute("SELECT MIN(published), MAX(published) FROM corpus").fetchone())
    print("by year:")
    for r in con.execute("SELECT substr(published,1,4), COUNT(*) FROM corpus GROUP BY 1 ORDER BY 1"):
        print(f"  {r[0]}: {r[1]:,}")
    dup_titles = con.execute("SELECT COUNT(*) FROM (SELECT title FROM corpus GROUP BY title HAVING COUNT(*)>1)").fetchone()[0]
    print(f"titles appearing >1x (cross-source syndication): {dup_titles:,}")
    import os
    print(f"db size MB: {os.path.getsize(BASE/'media360.db')/1e6:.1f}")

def search(q):
    con = sqlite3.connect(BASE / "media360.db")
    t0 = time.time()
    rows = con.execute("""SELECT c.published, c.source_name, c.title, c.link FROM corpus_fts f
        JOIN corpus c ON c.rowid=f.rowid WHERE corpus_fts MATCH ? ORDER BY c.published DESC LIMIT 10""",
        (f'"{q}"',)).fetchall()
    n = con.execute("SELECT COUNT(*) FROM corpus_fts WHERE corpus_fts MATCH ?", (f'"{q}"',)).fetchone()[0]
    print(f"query {q!r}: {n:,} matches in {(time.time()-t0)*1000:.0f} ms")
    for r in rows: print(" ", r[0], r[1], r[2][:90])

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "stats"
    {"sitemaps": run_sitemaps, "gnews": run_gnews, "gdelt": run_gdelt,
     "wayback": run_wayback, "merge": merge, "stats": stats}.get(cmd, lambda: search(sys.argv[2]))()
