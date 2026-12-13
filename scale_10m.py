#!/usr/bin/env python3
"""Merge staging_*10m.db + staging_cc_gdelt.db into media360.db corpus with
quality tiers + relevance. Backfills existing rows:
  google_news_rss/gdelt_doc/rss_live -> A (real titles)
  sitemap_archive -> B (slug titles)
  wayback_official_snapshot -> C (snapshot metadata)
Usage: python3 scale_10m.py merge|stats|search <q>|fts
FTS rebuild is separate (deferred) via `fts` command.
"""
import sqlite3, sys, time
from pathlib import Path
BASE = Path(__file__).parent
STAGING = ["staging_bulk10m.db", "staging_cc_gdelt.db"]  # wp+sitemaps+research already merged

def con():
    c = sqlite3.connect(BASE / "media360.db", timeout=120)
    c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA synchronous=OFF")
    c.execute("PRAGMA cache_size=-50000"); c.execute("PRAGMA temp_store=FILE")
    c.execute("PRAGMA mmap_size=0")
    cols = [r[1] for r in c.execute("PRAGMA table_info(corpus)")]
    for col, typ in [("tier", "TEXT"), ("relevance", "TEXT"), ("snippet", "TEXT")]:
        if col not in cols:
            c.execute(f"ALTER TABLE corpus ADD COLUMN {col} {typ}")
    c.commit(); return c

def backfill(c):
    if c.execute("SELECT EXISTS(SELECT 1 FROM corpus WHERE tier IS NULL)").fetchone()[0] == 0:
        return
    c.execute("UPDATE corpus SET tier='A' WHERE tier IS NULL AND source_type IN ('google_news_rss','gdelt_doc','rss_live')")
    c.execute("UPDATE corpus SET tier='B' WHERE tier IS NULL AND source_type='sitemap_archive'")
    c.execute("UPDATE corpus SET tier='C' WHERE tier IS NULL AND source_type='wayback_official_snapshot'")
    c.execute("UPDATE corpus SET tier='B' WHERE tier IS NULL")
    c.execute("UPDATE corpus SET relevance='egypt_finance_media' WHERE relevance IS NULL AND (title LIKE '%مصر%' OR title LIKE '%Egypt%')")
    c.execute("UPDATE corpus SET relevance='arab_finance_media' WHERE relevance IS NULL")
    c.execute("UPDATE corpus SET snippet='' WHERE snippet IS NULL")
    c.commit()

def merge():
    c = con()  # backfill already applied in earlier merge runs
    c.execute("DROP INDEX IF EXISTS idx_corpus_pub"); c.execute("DROP INDEX IF EXISTS idx_corpus_src"); c.commit()
    print("before", c.execute("SELECT COUNT(*) FROM corpus").fetchone()[0], flush=True)
    for name in STAGING:
        p = BASE / name
        if not p.exists():
            print(name, "missing, skip"); continue
        c.execute("ATTACH DATABASE ? AS st", (str(p),))
        try:
            n_st = c.execute("SELECT COUNT(*) FROM st.entries").fetchone()[0]
        except Exception as e:
            print(name, "no entries table", e); c.execute("DETACH st"); continue
        t = time.time(); before = c.total_changes
        c.execute("""INSERT OR IGNORE INTO corpus(hash,source_name,source_type,title,link,published,fetched_at,tier,relevance,snippet)
            SELECT hash,source_name,source_type,title,link,published,fetched_at,tier,relevance,snippet
            FROM st.entries WHERE title IS NOT NULL AND title<>'' AND link IS NOT NULL AND published IS NOT NULL AND published>='2000-01-01'""")
        inserted = c.total_changes - before
        c.commit()
        before = c.total_changes
        upgraded = 0  # upgrade join skipped for remaining staging (WP upgrade already applied; A/B dup overlap minimal)
        c.commit(); c.execute("DETACH st")
        print(name, "staging", n_st, "inserted", inserted, "upgraded_to_A", upgraded,
              "sec", round(time.time()-t,1), "total_now", c.execute("SELECT COUNT(*) FROM corpus").fetchone()[0], flush=True)
    stats(c)

def stats(c=None):
    c = c or con()
    print("TOTAL", c.execute("SELECT COUNT(*) FROM corpus").fetchone()[0])
    print("by tier", c.execute("SELECT tier,COUNT(*) FROM corpus GROUP BY 1 ORDER BY 1").fetchall())
    print("by relevance", c.execute("SELECT relevance,COUNT(*) FROM corpus GROUP BY 1 ORDER BY 2 DESC").fetchall())
    print("by tier+relevance", c.execute("SELECT tier,relevance,COUNT(*) FROM corpus GROUP BY 1,2 ORDER BY 1,3 DESC").fetchall())
    print("by source_type", c.execute("SELECT source_type,COUNT(*) FROM corpus GROUP BY 1 ORDER BY 2 DESC").fetchall())
    print("range/sources", c.execute("SELECT MIN(published),MAX(published),COUNT(DISTINCT source_name) FROM corpus").fetchone())
    print("egypt in title", c.execute("SELECT COUNT(*) FROM corpus WHERE title LIKE '%مصر%' OR title LIKE '%Egypt%'").fetchone()[0])
    print("since2024", c.execute("SELECT COUNT(*) FROM corpus WHERE published>='2024-01-01'").fetchone()[0])
    for tier in "ABC":
        rows = c.execute("SELECT source_name,published,substr(title,1,90),link FROM corpus WHERE tier=? ORDER BY published DESC LIMIT 3", (tier,)).fetchall()
        print("sample tier", tier, rows)

def fts():
    c = con(); t = time.time()
    c.execute("DROP TABLE IF EXISTS corpus_fts")
    c.execute("CREATE VIRTUAL TABLE corpus_fts USING fts5(title, content='corpus', content_rowid='rowid')")
    c.execute("INSERT INTO corpus_fts(rowid,title) SELECT rowid,title FROM corpus")
    c.commit()
    print("fts rebuilt sec", round(time.time()-t,1), "rows", c.execute("SELECT COUNT(*) FROM corpus_fts").fetchone()[0])

def search(q):
    c = con(); t = time.time()
    rows = c.execute("""SELECT c.source_name,c.published,c.tier,substr(c.title,1,110),c.link
        FROM corpus_fts f JOIN corpus c ON c.rowid=f.rowid
        WHERE corpus_fts MATCH ? ORDER BY c.published DESC LIMIT 10""", (f'"{q}"',)).fetchall()
    n = c.execute("SELECT COUNT(*) FROM corpus_fts WHERE corpus_fts MATCH ?", (f'"{q}"',)).fetchone()[0]
    print(q, "matches", n, "ms", round((time.time()-t)*1000))
    for r in rows: print(r)

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "stats"
    if cmd == "merge": merge()
    elif cmd == "stats": stats()
    elif cmd == "fts": fts()
    elif cmd == "search": search(sys.argv[2])
