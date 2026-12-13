#!/usr/bin/env python3
"""Dashboard v2 (council rounds 11-14): 8am brief first, triage inbox capped,
Arabic labels, clickable sources, approval queue + campaign visible, data-as-of."""
import html, json, sqlite3
from pathlib import Path
from datetime import datetime, timezone
ROOT = Path(__file__).parent
AR_SENT = {"positive":"إيجابي","negative":"سلبي","neutral":"محايد (لا إشارة معجمية)"}
AR_VERDICT = {"official_text_overlap_found":"يوجد نص رسمي مطابق — يحتاج مراجعة",
 "supported_by_official_source":"مدعوم باستشهاد (تسمية قديمة)",
 "insufficient_evidence":"الدليل غير كافٍ — يُحال لمراجع بشري",
 "contradicted_or_needs_review":"تعارض محتمل (نفي/رقم) — مراجعة إلزامية"}
AR_CAT = {"gnews_ar":"استعلامات أخبار عربية","gnews_en":"استعلامات أخبار إنجليزية","gnews_social":"ذكر عام لمنصات",
 "egypt_news":"أخبار مصرية مباشرة","egypt_finance":"مالية مصرية","official":"جهات رسمية",
 "intl_arabic":"عربي دولي","intl_english":"إنجليزي دولي","bing_news":"استعلامات Bing","gdelt":"GDELT","reddit":"Reddit"}

def build():
    con = sqlite3.connect(ROOT/"media360.db"); esc = html.escape
    q = lambda s,*a: con.execute(s,a).fetchall()
    total = q("SELECT COUNT(*) FROM items")[0][0]
    flagged = q("SELECT COUNT(*) FROM items WHERE flagged=1")[0][0]
    no_topic = q("SELECT COUNT(*) FROM items WHERE topics='[]'")[0][0]
    triage = q("SELECT title,source_name,link,importance,sentiment FROM items WHERE flagged=1 ORDER BY importance DESC,id DESC LIMIT 12")
    queue = q("SELECT draft_ar,state,created_at FROM approval_queue ORDER BY id DESC LIMIT 10")
    camps = q("SELECT size,example FROM campaigns ORDER BY size DESC LIMIT 10") if q("SELECT name FROM sqlite_master WHERE name='campaigns'") else []
    vers = q("""SELECT i.title,v.verdict,v.confidence,v.citation_url FROM verifications v JOIN items i ON i.id=v.item_id
                ORDER BY v.id DESC LIMIT 15""")
    src = q("SELECT category,COUNT(*),SUM(status='ok') FROM sources GROUP BY category ORDER BY 2 DESC")
    cs_path = ROOT/"corpus10m_stats.json"
    cs = json.loads(cs_path.read_text()) if cs_path.exists() else {}
    if cs:
        rel_relevant = sum(cs["relevance"].get(k,0) for k in
            ("egypt_finance_media","arab_finance_media","global_finance_media","research_finance_media","research_egypt"))
        corpus_html = (f'<div class="brief"><h2 style="color:#fff">المدونة التاريخية (Corpus)</h2>'
            f'<p>{cs["total"]:,} مدخلًا فريدًا مؤرخًا بمصدر ورابط (حذف مكرر ببصمة الرابط) · '
            f'{cs["distinct_sources"]:,} اسم مصدر · {cs["range"][0]} ← {cs["range"][1]}</p>'
            f'<p>الجودة بمستويات صريحة: A عنوان حقيقي كامل {cs["tier"].get("A",0):,} · '
            f'B عنوان مشتق من الرابط {cs["tier"].get("B",0):,} · C لقطات وصفية {cs["tier"].get("C",0):,}. '
            f'ذو صلة مصر/مالية/إعلام/بحث: {rel_relevant:,}؛ الباقي عام موسوم كذلك. '
            f'يذكر مصر/Egypt في العنوان: {cs["egypt_in_title"]:,}.</p><ul>'
            + "".join(f"<li>{esc(str(a))}: {b:,}</li>" for a,b in sorted(cs["source_type"].items(), key=lambda x:-x[1])) + "</ul>"
            f'<p>التعريف والحدود في CORPUS_10M.md — لا نسمي B/C عالية الجودة، والمدخل ليس نصًا كاملًا ولا حقيقة موثقة.</p></div>')
    else:
        corpus_html = ""
    asof = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    def rows_html(rows, fn): return "".join(fn(r) for r in rows)
    doc = f"""<!DOCTYPE html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<title>ميديا 360 — مكتب عمليات إعلامية</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;background:#f7f5ef;color:#1c2b26;max-width:1100px}}
h1,h2{{color:#214f45}}table{{border-collapse:collapse;width:100%;margin:8px 0 24px;background:#fff}}
td,th{{border:1px solid #dce3d7;padding:6px 8px;font-size:14px;text-align:right}}th{{background:#214f45;color:#fff}}
.kpi{{display:inline-block;background:#fff;border:1px solid #dce3d7;border-radius:10px;padding:10px 16px;margin:4px}}
.kpi b{{font-size:20px;color:#214f45;display:block}}.brief{{background:#214f45;color:#fff;border-radius:12px;padding:16px 20px}}
a{{color:#214f45}}</style></head><body>
<h1>ميديا 360 — مكتب العمليات الإعلامية (نموذج أولي)</h1>
<p>البيانات حتى: {asof} · مصادر عامة فقط · لا نشر تلقائيًا؛ كل مسودة بموافقة بشرية مسماة.</p>
<div class="brief"><h2 style="color:#fff">موجز الصباح — ما يحتاجك أولًا</h2>
<p>عناصر مُعلَّمة للمراجعة: <b>{flagged}</b> من {total} عنصرًا. القائمة أدناه مقصوصة على أهم ١٢ عنصرًا فقط —
الهدف «١٢ عنصرًا يحتاجونك» لا «{flagged} مُعلَّمًا». عناصر بلا موضوع مصنف: {no_topic} ({round(100*no_topic/max(1,total),1)}٪) وتُعرض صراحة لا تُخفى.</p></div>
{corpus_html}
<h2>صندوق الفرز — أهم ١٢</h2><table><tr><th>العنوان (قابل للنقر للمصدر)</th><th>المصدر</th><th>الأهمية</th><th>المشاعر</th></tr>
{rows_html(triage, lambda r: f'<tr><td><a href="{esc(r[2] or "#")}" target="_blank" rel="noopener">{esc(r[0][:160])}</a></td><td>{esc(r[1])}</td><td>{r[3]}</td><td>{AR_SENT.get(r[4],r[4])}</td></tr>')}
</table>
<h2>قائمة الموافقة البشرية</h2><table><tr><th>المسودة</th><th>الحالة</th><th>أُنشئت</th></tr>
{rows_html(queue, lambda r: f'<tr><td>{esc(r[0][:200])}</td><td>{esc(r[1])}</td><td>{esc(r[2][:16])}</td></tr>')}
</table>
<h2>عناقيد النصوص شبه المكررة (النية والتنسيق غير معروفين من التشابه وحده)</h2>
<table><tr><th>الحجم</th><th>مثال</th></tr>
{rows_html(camps, lambda r: f'<tr><td>{r[0]}</td><td>{esc(r[1][:160])}</td></tr>')}
</table>
<h2>مطابقة الأدلة الرسمية أو الإحالة للمراجعة</h2><table><tr><th>الادعاء</th><th>النتيجة</th><th>درجة التطابق</th><th>المصدر</th></tr>
{rows_html(vers, lambda r: f'<tr><td>{esc(r[0][:140])}</td><td>{AR_VERDICT.get(r[1],r[1])}</td><td>{r[2]}</td><td><a href="{esc(r[3] or "#")}" target="_blank" rel="noopener">رابط</a></td></tr>')}
</table>
<h2>صحة المصادر (استعلامات الأخبار ليست ناشرين مستقلين)</h2><table><tr><th>الفئة</th><th>مسجل</th><th>استجاب</th></tr>
{rows_html(src, lambda r: f'<tr><td>{AR_CAT.get(r[0],r[0])}</td><td>{r[1]}</td><td>{r[2]}</td></tr>')}
</table>
<p>حدود صريحة: فيسبوك/X/تيك توك لا تُجلب مباشرة بلا حساب/API رسمي؛ التصنيف قواعد شفافة بلا دقة مقاسة على بيانات ميدانية بعد؛
المطابقة النصية ليست إثبات حقيقة.</p>
</body></html>"""
    (ROOT/"dashboard.html").write_text(doc, encoding="utf-8")
    print("dashboard built", len(doc))

if __name__ == "__main__":
    build()
