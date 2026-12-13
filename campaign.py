#!/usr/bin/env python3
"""Campaign / comment-hijacking detection module.
Near-duplicate clustering (64-bit SimHash + banding + union-find) over ingested text,
plus question extraction for grievance-vs-question triage.
Motivation (observed 13 Dec 2026): official MoF hackathon posts were flooded by
coordinated near-identical grievance comments (fifth-batch teacher candidates),
drowning real questions. Generic sentiment counts that flood as 'engagement';
this module separates organized near-duplicate clusters from organic items."""
import hashlib, json, re, sqlite3, collections
from pathlib import Path
ROOT = Path(__file__).parent

def norm_tokens(s):
    s = re.sub(r"[ً-ٰٟ]","",s)                      # strip diacritics
    s = s.translate(str.maketrans("إأآةىؤئ","اااهيوي"))
    return re.findall(r"[\w\u0600-\u06FF]+", s.lower())

def simhash(tokens):
    v = [0]*64
    for t in tokens:
        h = int(hashlib.md5(t.encode()).hexdigest()[:16],16)
        for i in range(64):
            v[i] += 1 if (h>>i)&1 else -1
    out = 0
    for i in range(64):
        if v[i] > 0: out |= 1<<i
    return out

def cluster(rows, max_dist=6, min_size=3):
    """rows: [(id,title,source)] -> clusters of near-duplicates."""
    hashes = [(r, simhash(norm_tokens(r[1]))) for r in rows if len(norm_tokens(r[1]))>=4]
    parent = list(range(len(hashes)))
    def find(x):
        while parent[x]!=x: parent[x]=parent[parent[x]]; x=parent[x]
        return x
    def union(a,b):
        ra,rb=find(a),find(b)
        if ra!=rb: parent[ra]=rb
    # council fix: exact-hash pre-grouping so a >400 flood clusters instead of vanishing
    exact = collections.defaultdict(list)
    for idx,(_,h) in enumerate(hashes): exact[h].append(idx)
    for idxs in exact.values():
        for j in idxs[1:]: union(idxs[0], j)
    bands = collections.defaultdict(list)
    for idx,(_,h) in enumerate(hashes):
        for b in range(4):
            bands[(b,(h>>(b*16))&0xFFFF)].append(idx)
    compared = 0
    for idxs in bands.values():
        if len(idxs) > 400:
            # compare representatives only: first member vs a sample, union flood members via exact groups above
            reps = idxs[::max(1,len(idxs)//50)][:50]
            for i in range(len(reps)):
                for j in range(i+1,len(reps)):
                    compared += 1
                    if bin(hashes[reps[i]][1]^hashes[reps[j]][1]).count("1") <= max_dist:
                        union(reps[i],reps[j])
            continue
        for i in range(len(idxs)):
            for j in range(i+1,len(idxs)):
                compared += 1
                if bin(hashes[idxs[i]][1]^hashes[idxs[j]][1]).count("1") <= max_dist:
                    union(idxs[i],idxs[j])
    groups = collections.defaultdict(list)
    for idx in range(len(hashes)): groups[find(idx)].append(hashes[idx][0])
    clusters = [g for g in groups.values() if len(g)>=min_size]
    clusters.sort(key=len, reverse=True)
    return clusters, compared, len(hashes)

QWORDS = ["؟","?","هل ","كيف ","متى","أين","لماذا","ما هي","ما هو","كم ","مين ","إزاي","ازاي","امتى","فين","ليه","ايه","إيه","كام ","عايز أعرف","عايز اعرف"]
def questions(rows):
    # word-boundary-ish: avoid كيفية matching كيف; rhetorical grievances flagged separately in report
    out=[]
    for r in rows:
        t=" "+r[1]+" "
        if any(q in t for q in QWORDS) and "كيفية" not in r[1][:6]:
            out.append(r)
    return out

def import_comments_csv(path):
    """Stage-2 route: MoF page-admin export / manual CSV. Columns: text[,source].
    No platform scraping. Returns rows [(id,text,source)] with multiplicity preserved."""
    import csv
    rows=[]
    with open(path,encoding="utf-8-sig") as f:
        for i,row in enumerate(csv.DictReader(f)):
            text=(row.get("text") or row.get("comment") or "").strip()
            if text: rows.append((i,text,row.get("source","comment_import")))
    return rows

def main():
    con = sqlite3.connect(ROOT/"media360.db")
    rows = con.execute("SELECT id,title,source_name FROM items").fetchall()
    clusters, compared, hashed = cluster(rows)
    qs = questions(rows)
    in_clusters = sum(len(c) for c in clusters)
    report = {
      "items_scanned": len(rows), "items_hashed": hashed, "pairwise_compared": compared,
      "clusters_min3": len(clusters), "items_in_clusters": in_clusters,
      "cluster_share_pct": round(100*in_clusters/max(1,len(rows)),2),
      "largest_cluster": len(clusters[0]) if clusters else 0,
      "questions_found": len(qs),
      "top_clusters": [{"size":len(c),"sources":sorted({x[2] for x in c})[:6],
                        "examples":[x[1][:140] for x in c[:3]]} for c in clusters[:15]],
      "question_examples": [q[1][:140] for q in qs[:10]],
    }
    (ROOT/"campaign_report.json").write_text(json.dumps(report,ensure_ascii=False,indent=1),encoding="utf-8")
    con.execute("""CREATE TABLE IF NOT EXISTS campaigns(id INTEGER PRIMARY KEY,size INTEGER,sources TEXT,example TEXT)""")
    con.execute("DELETE FROM campaigns")
    for c in clusters[:100]:
        con.execute("INSERT INTO campaigns(size,sources,example) VALUES (?,?,?)",
                    (len(c), json.dumps(sorted({x[2] for x in c}),ensure_ascii=False), c[0][1][:300]))
    con.commit()
    print(json.dumps({k:v for k,v in report.items() if k not in ("top_clusters","question_examples")},ensure_ascii=False))
    for c in report["top_clusters"][:5]:
        print("CLUSTER",c["size"],c["examples"][0][:100])

if __name__ == "__main__":
    main()
