#!/usr/bin/env python3
"""Fast bulk merge: append staging_bulk10m into a new corpus table without
per-row PK B-tree inserts, then unique-index and swap. Dedup vs existing
corpus via hash NOT IN; bulk internal dedup already by staging PK.
CC staging already merged (count verified in merge log total 6,432,378).
"""
import sqlite3, time
from pathlib import Path
BASE = Path(__file__).parent
c = sqlite3.connect(BASE / "media360.db", timeout=120)
c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA synchronous=OFF")
c.execute("PRAGMA cache_size=-50000"); c.execute("PRAGMA temp_store=FILE")
print("checkpoint", c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone(), flush=True)
t0 = time.time()
exists = c.execute("SELECT name FROM sqlite_master WHERE name='corpus_new'").fetchone()
n_new = c.execute("SELECT COUNT(*) FROM corpus_new").fetchone()[0] if exists else 0
if n_new >= 6432378:
    print("reusing corpus_new copy", n_new, flush=True)
else:
    c.execute("DROP TABLE IF EXISTS corpus_new")
    c.execute("""CREATE TABLE corpus_new(hash TEXT, source_name TEXT, source_type TEXT,
        title TEXT, link TEXT, published TEXT, fetched_at TEXT, tier TEXT, relevance TEXT, snippet TEXT)""")
    c.execute("INSERT INTO corpus_new SELECT hash,source_name,source_type,title,link,published,fetched_at,tier,relevance,snippet FROM corpus")
    c.commit(); print("copied existing", c.execute("SELECT COUNT(*) FROM corpus_new").fetchone()[0], round(time.time()-t0,1), flush=True)
if n_new > 10000000:
    print("bulk already appended, skipping insert", flush=True)
else:
    c.execute("ATTACH DATABASE ? AS st", (str(BASE / "staging_bulk10m.db"),))
    c.execute("""INSERT INTO corpus_new SELECT hash,source_name,source_type,title,link,published,fetched_at,tier,relevance,snippet
        FROM st.entries WHERE title IS NOT NULL AND title<>'' AND link IS NOT NULL
        AND published IS NOT NULL AND published>='2000-01-01'""")
    c.commit(); print("after bulk (pre-dedup)", c.execute("SELECT COUNT(*) FROM corpus_new").fetchone()[0], round(time.time()-t0,1), flush=True)
    c.execute("DETACH st")
c.execute("CREATE INDEX IF NOT EXISTS idx_corpus_new_hash ON corpus_new(hash)")
c.commit(); print("hash index done", round(time.time()-t0,1), flush=True)
c.execute("ATTACH DATABASE ? AS st", (str(BASE / "staging_bulk10m.db"),))
c.execute("DROP TABLE IF EXISTS dup_hashes")
c.execute("CREATE TEMP TABLE dup_hashes AS SELECT hash FROM corpus INTERSECT SELECT hash FROM st.entries")
print("dup hashes", c.execute("SELECT COUNT(*) FROM dup_hashes").fetchone()[0], round(time.time()-t0,1), flush=True)
c.execute("DETACH st")
c.execute("DELETE FROM corpus_new WHERE rowid>6432378 AND hash IN (SELECT hash FROM dup_hashes)")
c.commit(); print("dedup done, total", c.execute("SELECT COUNT(*) FROM corpus_new").fetchone()[0], round(time.time()-t0,1), flush=True)
c.execute("DROP TABLE IF EXISTS corpus_fts")
c.execute("ALTER TABLE corpus RENAME TO corpus_old")
c.execute("ALTER TABLE corpus_new RENAME TO corpus")
c.execute("ALTER INDEX idx_corpus_new_hash RENAME TO idx_corpus_hash")
c.commit(); print("swapped", round(time.time()-t0,1), flush=True)
print("total", c.execute("SELECT COUNT(*) FROM corpus").fetchone()[0])
c.execute("DROP TABLE corpus_old"); c.commit()
print("old dropped", round(time.time()-t0,1), flush=True)
print(c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone())
