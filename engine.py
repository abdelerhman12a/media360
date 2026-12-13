#!/usr/bin/env python3
"""Media360 info engine — evidence-first media operations prototype (MED-04).
Stdlib only. No API keys, no signups, public sources only.
Pipeline: ingest 300+ sources -> dedup -> classify (topic/entity/importance/sentiment,
transparent Arabic keyword rules) -> flag MoF/tax/rumor items -> verify flagged claims
against official-source evidence store (citations + confidence or 'insufficient evidence')
-> approval queue with undo + audit log -> static HTML dashboard + JSON/CSV export.
"""
import concurrent.futures as cf, csv, hashlib, html, json, re, sqlite3, sys, time
import urllib.request, urllib.error, xml.etree.ElementTree as ET
from pathlib import Path
from datetime import datetime, timezone
from arabic import classify as _classify2, has_negation, numbers as _numbers, normalize as _norm, tokens as _tokens

ROOT = Path(__file__).parent
DB = ROOT / "media360.db"
UA = {"User-Agent": "Media360InfoEngine/0.2 (research prototype; public sources; contact: hackathon team)"}
MAX_BYTES = 2_000_000
TIMEOUT = 12

# ---------- classification rules (transparent, Arabic finance) ----------
TOPICS = {
 "ضرائب": ["ضريبة","ضرائب","الممولين","الفاتورة الإلكترونية","قيمة مضافة","تهرب ضريبي","تيسيرات ضريبية"],
 "جمارك": ["جمارك","جمركي","تعريفة جمركية","الإفراج الجمركي"],
 "موازنة ودين": ["موازنة","عجز","دين عام","أذون خزانة","سندات","خدمة الدين","فائض أولي"],
 "عملة وتضخم": ["دولار","جنيه","تضخم","سعر الصرف","تعويم","احتياطي نقدي","أسعار الفائدة","فائدة"],
 "بورصة واستثمار": ["بورصة","أسهم","مؤشر","طروحات","استثمار أجنبي","خصخصة","صندوق مصر السيادي"],
 "دعم وأسعار": ["دعم","بنزين","كهرباء","تموين","خبز","غلاء","أسعار السلع","سكر","زيت"],
 "بنوك وتمويل": ["بنك","بنوك","شهادات","قروض","شمول مالي","إنستاباي","محافظ إلكترونية"],
 "تجارة وسياحة": ["صادرات","واردات","قناة السويس","سياحة","تحويلات المصريين","ميزان تجاري"],
 "عقارات وإسكان": ["عقارات","إسكان","عاصمة إدارية","ضريبة عقارية","تمويل عقاري"],
 "تكنولوجيا وذكاء اصطناعي": ["ذكاء اصطناعي","هاكاثون","إيتيدا","تحول رقمي","شركات ناشئة","تكنولوجيا مالية"],
 "شائعات وتوضيح": ["شائعة","شائعات","نفي","حقيقة","متداول","إشاعة","توضيح رسمي"],
}
ENTITIES = ["وزارة المالية","أحمد كجوك","مصلحة الضرائب","مصلحة الجمارك","البنك المركزي","حسن عبدالله",
 "البورصة المصرية","صندوق النقد","مجلس الوزراء","مصطفى مدبولي","وزارة التموين","وزارة البترول",
 "وزارة الكهرباء","وزارة الاتصالات","إيتيدا","الرقابة المالية","صندوق مصر السيادي","هيئة قناة السويس"]
POS = ["ارتفاع","نمو","زيادة","تحسن","نجاح","فائض","مكاسب","انتعاش","توسع","إنجاز","تراجع التضخم","استقرار"]
NEG = ["انخفاض","تراجع","أزمة","خسائر","عجز","غلاء","ارتفاع الأسعار","انهيار","ركود","تدهور","شكاوى","غضب"]
FLAG_TERMS = ["وزارة المالية","وزير المالية","كجوك","مصلحة الضرائب","التيسيرات الضريبية","شائعة","شائعات","نفي","إشاعة"]

def classify(title, summary=""):
    t,en,s,i,f,_sarc = _classify2(title, summary)
    return t,en,s,i,f

# ---------- fetching / parsing ----------
def fetch(url):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        return r.status, r.read(MAX_BYTES)

def parse_feed(data):
    items = []
    root = ET.fromstring(data)
    for it in root.iter():
        if it.tag.rsplit('}',1)[-1] in ("item","entry"):
            def txt(name):
                for c in it:
                    if c.tag.rsplit('}',1)[-1] == name:
                        if name == "link" and c.get("href"): return c.get("href")
                        return (c.text or "").strip()
                return ""
            title = html.unescape(txt("title"))
            if title:
                items.append({"title": title, "link": txt("link"),
                              "published": txt("pubDate") or txt("published") or txt("updated"),
                              "summary": re.sub("<[^>]+>","",html.unescape(txt("description") or txt("summary")))[:400]})
    return items

def parse_html(data):
    text = data.decode("utf-8","ignore")
    items, seen = [], set()
    for m in re.finditer(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', text, re.S|re.I):
        title = re.sub("<[^>]+>","",m.group(2)); title = html.unescape(title).strip()
        title = re.sub(r"\s+"," ",title)
        if 25 <= len(title) <= 220 and title not in seen:
            seen.add(title); items.append({"title": title, "link": m.group(1), "published":"", "summary":""})
        if len(items) >= 40: break
    return items

def parse_gdelt(data):
    j = json.loads(data.decode("utf-8","ignore"))
    return [{"title": a.get("title",""), "link": a.get("url",""),
             "published": a.get("seendate",""), "summary": a.get("domain","")}
            for a in j.get("articles",[]) if a.get("title")]

def ingest_source(src):
    t0 = time.time()
    try:
        status, data = fetch(src["url"])
        if src["type"] == "gdelt": items = parse_gdelt(data)
        elif src["type"] == "html": items = parse_html(data)
        else:
            try: items = parse_feed(data)
            except ET.ParseError: items = parse_html(data)
        return src, "ok", status, items, round(time.time()-t0,2), ""
    except Exception as e:
        return src, "failed", getattr(e,"code",0), [], round(time.time()-t0,2), f"{type(e).__name__}: {e}"[:160]

# ---------- DB ----------
def init_db():
    con = sqlite3.connect(DB); c = con.cursor()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS sources(id INTEGER PRIMARY KEY,name TEXT,url TEXT,type TEXT,language TEXT,category TEXT,status TEXT,http INTEGER,items INTEGER,error TEXT,checked_at TEXT);
    CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY,hash TEXT UNIQUE,source_id INTEGER,source_name TEXT,title TEXT,link TEXT,published TEXT,summary TEXT,topics TEXT,entities TEXT,sentiment TEXT,importance INTEGER,flagged INTEGER,fetched_at TEXT);
    CREATE TABLE IF NOT EXISTS evidence(id INTEGER PRIMARY KEY,source_name TEXT,url TEXT,snippet TEXT,fetched_at TEXT);
    CREATE TABLE IF NOT EXISTS verifications(id INTEGER PRIMARY KEY,item_id INTEGER,verdict TEXT,confidence REAL,citation_url TEXT,citation_snippet TEXT,checked_at TEXT);
    CREATE TABLE IF NOT EXISTS approval_queue(id INTEGER PRIMARY KEY,item_id INTEGER,draft_ar TEXT,draft_en TEXT,state TEXT,created_at TEXT);
    CREATE TABLE IF NOT EXISTS audit_log(id INTEGER PRIMARY KEY,queue_id INTEGER,action TEXT,actor TEXT,note TEXT,at TEXT);
    """); con.commit(); return con

def run_ingest(con, workers=24):
    sources = json.loads((ROOT/"sources.json").read_text(encoding="utf-8"))
    now = datetime.now(timezone.utc).isoformat()
    stats = {"sources": len(sources), "ok":0, "failed":0, "raw_items":0, "new_items":0, "dup_items":0}
    t0 = time.time()
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        for src, state, http, items, secs, err in ex.map(ingest_source, sources):
            src["status"] = state; src["http"] = http; src["items_found"] = len(items)
            src["error"] = err; src["checked_at"] = now
            stats["ok" if state=="ok" else "failed"] += 1
            stats["raw_items"] += len(items)
            con.execute("INSERT OR REPLACE INTO sources VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (src["id"],src["name"],src["url"],src["type"],src["language"],src["category"],state,http,len(items),err,now))
            for it in items:
                norm = re.sub(r"\s+"," ",it["title"].strip().lower())
                h = hashlib.sha256(norm.encode()).hexdigest()
                topics, entities, sentiment, importance, flagged = classify(it["title"], it["summary"])
                cur = con.execute("""INSERT OR IGNORE INTO items(hash,source_id,source_name,title,link,published,summary,topics,entities,sentiment,importance,flagged,fetched_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (h,src["id"],src["name"],it["title"],it["link"],it["published"],it["summary"],
                     json.dumps(topics,ensure_ascii=False),json.dumps(entities,ensure_ascii=False),
                     sentiment,importance,int(flagged),now))
                if cur.rowcount: stats["new_items"] += 1
                else: stats["dup_items"] += 1
    con.commit()
    (ROOT/"sources.json").write_text(json.dumps(sources,ensure_ascii=False,indent=1),encoding="utf-8")
    stats["runtime_s"] = round(time.time()-t0,1)
    stats["dedup_rate"] = round(stats["dup_items"]/max(1,stats["raw_items"]),3)
    return stats

# ---------- evidence store + verification ----------
OFFICIAL = [("وزارة المالية","https://mof.gov.eg/"),("البنك المركزي","https://www.cbe.org.eg/ar"),
            ("مصلحة الضرائب","https://www.eta.gov.eg/ar"),("مجلس الوزراء","https://www.cabinet.gov.eg/"),
            ("الرقابة المالية","https://fra.gov.eg/"),("إيتيدا","https://itida.gov.eg/Arabic/Pages/default.aspx")]
STOP = set("في من إلى على أن إن ما لا لم لن هو هي كان كانت يتم تم بعد قبل عند لدى بين غير كل أي هذا هذه ذلك التي الذي مع عن أو ثم كما قد لقد مصر المصري المصرية".split())
def tokens(s): return {w for w in re.findall(r"[\w\u0600-\u06FF]+", s) if len(w)>2 and w not in STOP}

def seed_evidence(con):
    now = datetime.now(timezone.utc).isoformat(); seeded = 0
    pass  # versioned: keep history, dedup below
    for name, url in OFFICIAL:
        try:
            _, data = fetch(url)
            for it in parse_html(data)[:40]:
                link = it.get("link") or url
                if link.startswith("/"): link = url.rstrip("/") + link
                exists = con.execute("SELECT 1 FROM evidence WHERE snippet=? AND url=?",(it["title"],link)).fetchone()
                if not exists:
                    con.execute("INSERT INTO evidence(source_name,url,snippet,fetched_at) VALUES (?,?,?,?)",(name, link, it["title"], now)); seeded += 1
        except Exception as e:
            print(f"evidence seed failed {name}: {e}")
    con.commit(); return seeded

def verify_flagged(con, limit=200):
    now = datetime.now(timezone.utc).isoformat()
    ev = con.execute("SELECT source_name,url,snippet FROM evidence").fetchall()
    ev_tok = [(n,u,s,set(_tokens(s))) for n,u,s in ev]
    rows = con.execute("SELECT id,title FROM items WHERE flagged=1 ORDER BY importance DESC LIMIT ?",(limit,)).fetchall()
    out = {"checked":0,"supported":0,"insufficient":0}  # history kept, no DELETE
    for item_id, title in rows:
        tt = set(_tokens(title)); best = (0.0,"","","")
        for n,u,s,et in ev_tok:
            if not tt or not et: continue
            score = len(tt & et)/len(tt)
            if score > best[0]: best = (score,n,u,s)
        conf = round(best[0],3)
        # council guards: negation/number/antonym mismatch can never be "supported"
        if best[3] and conf>=0.35 and (has_negation(title) != has_negation(best[3]) or
                        (_numbers(title) and _numbers(best[3]) and _numbers(title) != _numbers(best[3]))):
            verdict = "contradicted_or_needs_review"
        elif conf >= 0.5 and len(tt & set(_tokens(best[3]))) >= 3:
            verdict = "official_text_overlap_found"
        else:
            verdict = "insufficient_evidence"
        out["checked"] += 1; out["supported" if verdict=="official_text_overlap_found" else "insufficient"] += 1
        con.execute("INSERT INTO verifications(item_id,verdict,confidence,citation_url,citation_snippet,checked_at) VALUES (?,?,?,?,?,?)",
                    (item_id,verdict,conf,best[2],best[3],now))
    con.commit(); return out

# ---------- approval queue + audit (approve/reject/undo) ----------
def queue_drafts(con, limit=20):
    now = datetime.now(timezone.utc).isoformat(); n=0
    rows = con.execute("""SELECT i.id,i.title,i.source_name FROM items i
        LEFT JOIN verifications v ON v.item_id=i.id WHERE i.flagged=1
        ORDER BY i.importance DESC LIMIT ?""",(limit,)).fetchall()
    for item_id,title,src in rows:
        if con.execute("SELECT 1 FROM approval_queue WHERE item_id=? AND state='pending'",(item_id,)).fetchone(): continue
        draft_ar = f"مسودة توضيح (قيد المراجعة البشرية): بخصوص ما تداولته {src} حول «{title[:120]}» — يُرجى الرجوع للبيانات الرسمية لوزارة المالية قبل النشر."
        draft_en = f"Draft clarification (human review required): regarding reporting by {src} on \"{title[:120]}\" — refer to official Ministry of Finance statements before publishing."
        con.execute("INSERT INTO approval_queue(item_id,draft_ar,draft_en,state,created_at) VALUES (?,?,?,'pending',?)",
                    (item_id,draft_ar,draft_en,now)); n+=1
    con.commit(); return n

def act(con, queue_id, action, actor=None, note=""):
    if not actor: raise ValueError("named actor required for audit")
    row = con.execute("SELECT state FROM approval_queue WHERE id=?",(queue_id,)).fetchone()
    if not row: raise ValueError("queue item not found")
    allowed = {"pending":{"approve","reject"},"approved":{"undo"},"rejected":{"undo"}}
    if action not in allowed.get(row[0],set()): raise ValueError(f"illegal transition {row[0]}->{action}")
    now = datetime.now(timezone.utc).isoformat()
    state = {"approve":"approved","reject":"rejected","undo":"pending"}[action]
    con.execute("UPDATE approval_queue SET state=? WHERE id=?",(state,queue_id))
    con.execute("INSERT INTO audit_log(queue_id,action,actor,note,at) VALUES (?,?,?,?,?)",
                (queue_id,action,actor,note,now)); con.commit()
    return state

def test_approval(con):
    row = con.execute("SELECT id FROM approval_queue ORDER BY id LIMIT 1").fetchone()
    if not row: return "no drafts to test"
    qid = row[0]
    seq = [act(con,qid,"approve",actor="selftest",note="e2e test"), act(con,qid,"undo",actor="selftest",note="e2e test undo"),
           act(con,qid,"reject",actor="selftest",note="e2e test"), act(con,qid,"undo",actor="selftest",note="restore pending")]
    audit = con.execute("SELECT COUNT(*) FROM audit_log WHERE queue_id=?",(qid,)).fetchone()[0]
    return {"queue_id":qid,"state_sequence":seq,"audit_entries":audit}

# ---------- exports + dashboard ----------
def export(con):
    rows = con.execute("SELECT source_name,title,link,published,topics,entities,sentiment,importance,flagged FROM items ORDER BY importance DESC, id DESC").fetchall()
    data = [dict(zip(["source","title","link","published","topics","entities","sentiment","importance","flagged"],r)) for r in rows]
    (ROOT/"items.json").write_text(json.dumps(data,ensure_ascii=False,indent=1),encoding="utf-8")
    with open(ROOT/"items.csv","w",newline="",encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=list(data[0].keys()) if data else ["source"]); w.writeheader(); w.writerows(data)
    return len(data)

def dashboard(con, stats, ver):
    def q(sql): return con.execute(sql).fetchall()
    src_ok = q("SELECT category,COUNT(*),SUM(status='ok'),SUM(items) FROM sources GROUP BY category ORDER BY 2 DESC")
    topics = {}
    for (t,) in q("SELECT topics FROM items"):
        for x in json.loads(t): topics[x] = topics.get(x,0)+1
    sent = dict(q("SELECT sentiment,COUNT(*) FROM items GROUP BY sentiment"))
    flagged = q("SELECT title,source_name,importance FROM items WHERE flagged=1 ORDER BY importance DESC LIMIT 25")
    vers = q("""SELECT i.title,v.verdict,v.confidence,v.citation_snippet FROM verifications v
                JOIN items i ON i.id=v.item_id ORDER BY v.confidence DESC LIMIT 25""")
    latest = q("SELECT title,source_name,sentiment,importance FROM items ORDER BY id DESC LIMIT 25")
    esc = html.escape
    def table(rows, heads):
        return "<table><tr>"+"".join(f"<th>{h}</th>" for h in heads)+"</tr>"+"".join(
            "<tr>"+"".join(f"<td>{esc(str(c))}</td>" for c in r)+"</tr>" for r in rows)+"</table>"
    doc = f"""<!DOCTYPE html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<title>Media360 — محرك معلومات ميديا 360</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;background:#f7f5ef;color:#1c2b26}}
h1{{color:#214f45}}table{{border-collapse:collapse;width:100%;margin:8px 0 24px;background:#fff}}
td,th{{border:1px solid #dce3d7;padding:6px 8px;font-size:14px;text-align:right}}
th{{background:#214f45;color:#fff}}.kpi{{display:inline-block;background:#fff;border:1px solid #dce3d7;
border-radius:10px;padding:12px 18px;margin:4px}}.kpi b{{font-size:22px;color:#214f45;display:block}}</style></head><body>
<h1>ميديا 360 — محرك المعلومات (نموذج أولي)</h1>
<p>رصد عام فقط، بلا مفاتيح API وبلا بيانات داخلية. كل مسودة قيد المراجعة البشرية قبل النشر.</p>
<div>
<span class="kpi"><b>{stats['sources']}</b>مصدر في السجل</span>
<span class="kpi"><b>{stats['ok']}</b>مصدر استجاب</span>
<span class="kpi"><b>{stats['failed']}</b>مصدر فشل</span>
<span class="kpi"><b>{stats['new_items']}</b>عنصر فريد</span>
<span class="kpi"><b>{stats['dup_items']}</b>مكرر محذوف</span>
<span class="kpi"><b>{ver.get('checked',0)}</b>ادعاء تم فحصه</span>
<span class="kpi"><b>{stats['runtime_s']}s</b>زمن الجلب</span></div>
<h2>تغطية المصادر حسب الفئة</h2>{table(src_ok,['الفئة','الإجمالي','استجاب','عناصر'])}
<h2>التصنيف بالموضوع</h2>{table(sorted(topics.items(),key=lambda x:-x[1]),['الموضوع','عناصر'])}
<h2>المشاعر</h2>{table(sorted(sent.items()),['المشاعر','عناصر'])}
<h2>عناصر مُعلَّمة (وزارة المالية / ضرائب / شائعات)</h2>{table(flagged,['العنوان','المصدر','الأهمية'])}
<h2>نتائج التحقق ضد الأدلة الرسمية</h2>{table(vers,['الادعاء','الحكم','الثقة','الاستشهاد الرسمي'])}
<h2>أحدث العناصر</h2>{table(latest,['العنوان','المصدر','المشاعر','الأهمية'])}
</body></html>"""
    (ROOT/"dashboard.html").write_text(doc,encoding="utf-8")

def main():
    con = init_db()
    stats = run_ingest(con); print("INGEST", json.dumps(stats))
    seeded = seed_evidence(con); print("EVIDENCE_SEEDED", seeded)
    ver = verify_flagged(con); print("VERIFY", json.dumps(ver))
    drafts = queue_drafts(con); print("DRAFTS_QUEUED", drafts)
    print("APPROVAL_TEST", json.dumps(test_approval(con), ensure_ascii=False) if "--selftest" in sys.argv else "skipped (use --selftest)")
    print("EXPORTED", export(con))
    dashboard(con, stats, ver)
    # summary counts
    for label, sql in [("items_total","SELECT COUNT(*) FROM items"),
                       ("flagged","SELECT COUNT(*) FROM items WHERE flagged=1"),
                       ("sentiment","SELECT sentiment,COUNT(*) FROM items GROUP BY sentiment"),
                       ("sources_by_status","SELECT status,COUNT(*) FROM sources GROUP BY status")]:
        print(label, con.execute(sql).fetchall())
    (ROOT/"run_stats.json").write_text(json.dumps({"ingest":stats,"evidence_seeded":seeded,"verify":ver,"drafts":drafts},ensure_ascii=False,indent=1),encoding="utf-8")

if __name__ == "__main__":
    main()
