#!/usr/bin/env python3
import sqlite3, json, time, collections
from pathlib import Path
BASE = Path(__file__).parent
c = sqlite3.connect(f"file:{BASE/'media360.db'}?mode=ro", uri=True, timeout=120)
c.execute("PRAGMA cache_size=-50000")
t0 = time.time()
tier = collections.Counter(); rel = collections.Counter(); tr = collections.Counter()
stype = collections.Counter(); sources = set(); mn = "9999"; mx = "0000"
egypt = 0; since2024 = 0; total = 0; samples = {}
for tier_v, rel_v, st_v, src, pub, title, link in c.execute(
        "SELECT tier,relevance,source_type,source_name,published,title,link FROM corpus"):
    total += 1; tier[tier_v] += 1; rel[rel_v] += 1; tr[f"{tier_v}|{rel_v}"] += 1
    stype[st_v] += 1; sources.add(src)
    if pub < mn: mn = pub
    if pub > mx: mx = pub
    if pub >= "2024-01-01": since2024 += 1
    if "مصر" in title or "Egypt" in title: egypt += 1
    if tier_v not in samples and len(title) > 30:
        samples[tier_v] = [pub, src, title[:120], link]
out = {"total": total, "tier": dict(tier), "relevance": dict(rel),
       "tier_relevance": dict(tr), "source_type": dict(stype),
       "distinct_sources": len(sources), "range": [mn, mx],
       "egypt_in_title": egypt, "since_2024": since2024,
       "samples": samples, "scan_sec": round(time.time()-t0, 1),
       "db_bytes": (BASE/"media360.db").stat().st_size,
       "page_count": c.execute("PRAGMA page_count").fetchone()[0],
       "freelist": c.execute("PRAGMA freelist_count").fetchone()[0],
       "page_size": c.execute("PRAGMA page_size").fetchone()[0]}
print(json.dumps(out, ensure_ascii=False, indent=1))
(BASE/"corpus10m_stats.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
