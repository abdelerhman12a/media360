#!/usr/bin/env python3
"""Build sources.json: 300+ real public sources for Egyptian finance/media monitoring.
Direct RSS/HTML feeds + Google News RSS topic queries (ar/en) + GDELT + Reddit public RSS.
No auth, no API keys. Dead feeds are marked honestly after the ingestion run."""
import json, urllib.parse, pathlib

OUT = pathlib.Path(__file__).parent / "sources.json"
S = []
def add(name, url, typ, lang, cat):
    S.append({"id": len(S)+1, "name": name, "url": url, "type": typ,
              "language": lang, "category": cat, "status": "untested"})

# --- A. Direct RSS feeds: Egyptian news ---
egy_rss = [
 ("اليوم السابع","https://www.youm7.com/rss/SectionRss?SectionID=65"),
 ("مصراوي","https://www.masrawy.com/rss"),
 ("المصري اليوم","https://www.almasryalyoum.com/rss/rssfeed"),
 ("الشروق","https://www.shorouknews.com/rss"),
 ("بوابة الأهرام","https://gate.ahram.org.eg/rss"),
 ("أخبار اليوم","https://akhbarelyom.com/rss"),
 ("الدستور","https://www.dostor.org/rss"),
 ("فيتو","https://www.vetogate.com/rss"),
 ("البوابة نيوز","https://www.albawabhnews.com/rss"),
 ("صدى البلد","https://www.elbalad.news/rss"),
 ("القاهرة 24","https://www.cairo24.com/rss"),
 ("الفجر","https://www.elfagr.org/rss"),
 ("الوطن","https://www.elwatannews.com/rss"),
 ("الجمهورية أونلاين","https://www.gomhuriaonline.com/rss"),
 ("الأسبوع","https://www.elaosboa.com/feed"),
 ("الموجز","https://www.elmogaz.com/rss"),
 ("أهل مصر","https://www.ahlmasrnews.com/rss"),
 ("تليجراف مصر","https://www.egypttelegraph.com/rss"),
 ("الحرية","https://www.alhorianews.com/feed"),
 ("بلدنا اليوم","https://www.baladnaelyoum.com/rss"),
 ("الطريق","https://www.altreeq.com/rss"),
 ("الأموال","https://www.alamwal.com/feed"),
 ("الصباح","https://www.elsaba7.com/feed"),
 ("المصير","https://www.almasir.com/feed"),
 ("النبأ","https://www.elnabaa.net/rss"),
 ("الديار","https://www.eldyar.net/feed"),
 ("كلمتنا","https://www.kelmetna.com/feed"),
 ("مصر تايمز","https://www.masrtimes.com/rss"),
 ("أوان مصر","https://www.awanmasr.com/feed"),
 ("القرار","https://www.alqarar.com/feed"),
]
for n,u in egy_rss: add(n,u,"rss","ar","egypt_news")

# --- Egyptian finance/business ---
fin_rss = [
 ("أموال الغد","https://amwalalghad.com/feed"),
 ("حابي","https://hapijournal.com/feed"),
 ("المال","https://almalnews.com/feed"),
 ("إيكونومي بلس","https://economyplusme.com/feed"),
 ("إنتربرايز","https://enterprise.press/feed"),
 ("مباشر مصر","https://www.mubasher.info/rss"),
 ("العربية للتمويل","https://www.arabfinance.com/rss"),
 ("البورصة نيوز","https://alborsaanews.com/feed"),
 ("مصر للأسواق","https://www.masralaswaq.com/feed"),
 ("الاستثمار العربي","https://www.arabinvest.com/feed"),
 ("بنوك مصر","https://www.bnokmisr.com/feed"),
 ("أموال","https://www.amwal.com/feed"),
 ("الاقتصادي","https://www.aleqtisadi.com/feed"),
 ("فيتو اقتصاد","https://www.vetogate.com/rss/economy"),
 ("اليوم السابع اقتصاد","https://www.youm7.com/rss/SectionRss?SectionID=297"),
]
for n,u in fin_rss: add(n,u,"rss","ar","egypt_finance")

# --- International Arabic ---
intl_ar = [
 ("BBC عربي","https://feeds.bbci.co.uk/arabic/rss.xml"),
 ("BBC عربي اقتصاد","https://feeds.bbci.co.uk/arabic/business/rss.xml"),
 ("الجزيرة","https://www.aljazeera.net/aljazeerarss"),
 ("سكاي نيوز عربية","https://www.skynewsarabia.com/rss.xml"),
 ("العربية","https://www.alarabiya.net/rss"),
 ("CNN بالعربية","https://arabic.cnn.com/api/v1/rss/rss.xml"),
 ("RT عربي","https://arabic.rt.com/rss"),
 ("DW عربي","https://rss.dw.com/rdf/rss-ar-all"),
 ("فرانس 24 عربي","https://www.france24.com/ar/rss"),
 ("يورونيوز عربي","https://arabic.euronews.com/rss"),
 ("اندبندنت عربية","https://www.independentarabia.com/rss"),
 ("الشرق للأخبار","https://asharq.com/feed"),
 ("الشرق بلومبرج","https://www.asharqbusiness.com/feed"),
 ("CNBC عربية","https://www.cnbcarabia.com/rss"),
 ("إرم نيوز","https://www.eremnews.com/feed"),
 ("البيان","https://www.albayan.ae/rss"),
 ("الخليج","https://www.alkhaleej.ae/rss"),
 ("النهار","https://www.annahar.com/rss"),
 ("القدس العربي","https://www.alquds.co.uk/feed"),
 ("العربي الجديد","https://www.alaraby.co.uk/rss"),
 ("زاوية","https://www.zawya.com/ar/rss"),
 ("مباشر","https://www.mubasher.info/rss"),
 ("أرقام","https://www.argaam.com/ar/rss"),
 ("الاقتصادية","https://www.aleqt.com/rss"),
 ("مال","https://maaal.com/feed"),
]
for n,u in intl_ar: add(n,u,"rss","ar","intl_arabic")

# --- English ---
en_rss = [
 ("BBC Business","https://feeds.bbci.co.uk/news/business/rss.xml"),
 ("BBC World","https://feeds.bbci.co.uk/news/world/rss.xml"),
 ("Al Jazeera English","https://www.aljazeera.com/xml/rss/all.xml"),
 ("Guardian Business","https://www.theguardian.com/business/rss"),
 ("Egypt Independent","https://www.egyptindependent.com/feed"),
 ("Daily News Egypt","https://dailynewsegypt.com/feed"),
 ("Egypt Today","https://www.egypttoday.com/rss"),
 ("Ahram Online","https://english.ahram.org.eg/rss"),
 ("Zawya English","https://www.zawya.com/en/rss"),
 ("Arab News Economy","https://www.arabnews.com/taxonomy/term/7/feed"),
 ("Gulf News Business","https://gulfnews.com/rss/business"),
 ("Khaleej Times Business","https://www.khaleejtimes.com/rss/business"),
 ("The National Business","https://www.thenationalnews.com/business/rss"),
 ("Middle East Monitor","https://www.middleeastmonitor.com/feed"),
 ("Mada Masr","https://www.madamasr.com/en/feed"),
]
for n,u in en_rss: add(n,u,"rss","en","intl_english")

# --- Official / government (HTML headline scrape; also evidence-store seeds) ---
gov = [
 ("وزارة المالية","https://mof.gov.eg/"),
 ("البنك المركزي المصري","https://www.cbe.org.eg/ar"),
 ("البورصة المصرية","https://www.egx.com.eg/ar/homepage.aspx"),
 ("رئاسة مجلس الوزراء","https://www.cabinet.gov.eg/"),
 ("وزارة الاتصالات","https://mcit.gov.eg/ar"),
 ("إيتيدا","https://itida.gov.eg/Arabic/Pages/default.aspx"),
 ("وزارة التخطيط","https://mped.gov.eg/"),
 ("وزارة الاستثمار","https://www.investinegypt.gov.eg/Arabic/Pages/default.aspx"),
 ("مصلحة الضرائب","https://www.eta.gov.eg/ar"),
 ("مصلحة الجمارك","https://www.customs.gov.eg/"),
 ("الجهاز المركزي للإحصاء","https://www.capmas.gov.eg/"),
 ("هيئة الرقابة المالية","https://fra.gov.eg/"),
 ("البنك الأهلي المصري","https://www.nbe.com.eg/NBE/E/"),
 ("بنك مصر","https://www.banquemisr.com/ar"),
 ("هيئة الاستعلامات","https://www.sis.gov.eg/"),
 ("وزارة التجارة والصناعة","https://www.mti.gov.eg/"),
 ("وزارة البترول","https://www.petroleum.gov.eg/ar"),
 ("وزارة الكهرباء","https://www.moee.gov.eg/"),
 ("وزارة التموين","https://www.msit.gov.eg/"),
 ("صندوق مصر السيادي","https://tsfe.com/ar"),
 ("المنطقة الاقتصادية لقناة السويس","https://www.sczone.eg/Arabic/Pages/default.aspx"),
 ("هيئة قناة السويس","https://www.suezcanal.gov.eg/Arabic/Pages/default.aspx"),
 ("البنك الدولي مصر","https://www.worldbank.org/ar/country/egypt"),
 ("صندوق النقد مصر","https://www.imf.org/ar/Countries/EGY"),
 ("ال impact hackathon","https://impacthackathon.itida.gov.eg/"),
]
for n,u in gov: add(n,u,"html","ar","official")

# --- Google News RSS topic queries (Arabic) ---
ar_topics = ["وزارة المالية مصر","أحمد كجوك","الضرائب مصر","مصلحة الضرائب","الجمارك مصر","الموازنة العامة مصر",
"الدين العام مصر","عجز الموازنة","البنك المركزي المصري","سعر الدولار مصر","سعر الجنيه","التضخم مصر",
"أسعار الفائدة مصر","البورصة المصرية","مؤشر EGX30","صندوق النقد مصر","قرض صندوق النقد","الدعم مصر",
"دعم الخبز","أسعار البنزين مصر","أسعار الكهرباء مصر","التموين مصر","الاستثمار مصر","الاستثمار الأجنبي مصر",
"الصادرات المصرية","الواردات مصر","عجز الميزان التجاري","السياحة مصر إيرادات","قناة السويس إيرادات",
"تحويلات المصريين بالخارج","الاحتياطي النقدي مصر","أذون الخزانة مصر","سندات مصر","التصنيف الائتماني مصر",
"الضريبة العقارية","الفاتورة الإلكترونية","التيسيرات الضريبية","ضريبة القيمة المضافة","التهرب الضريبي مصر",
"الاقتصاد المصري","الناتج المحلي مصر","معدل النمو مصر","البطالة مصر","الفقر مصر","الأجور مصر",
"المعاشات مصر","التأمينات مصر","الذهب مصر أسعار","العقارات مصر أسعار","الإسكان مصر","العاصمة الإدارية",
"المشروعات القومية مصر","الخصخصة مصر","طروحات البورصة مصر","الشركات الحكومية مصر","صندوق مصر السيادي",
"البنوك المصرية","شهادات الادخار مصر","القروض مصر","التمويل العقاري مصر","المشروعات الصغيرة مصر",
"ريادة الأعمال مصر","الشركات الناشئة مصر","التكنولوجيا المالية مصر","الذكاء الاصطناعي مصر حكومة",
"هاكاثون مصر","إيتيدا","وزارة الاتصالات مصر","التحول الرقمي مصر","الشائعات مصر اقتصاد","نفي شائعة وزارة المالية",
"بيان وزارة المالية","مؤتمر صحفي وزير المالية","الأسعار مصر","غلاء الأسعار مصر","سعر السكر مصر",
"سعر الزيت مصر","الأرز مصر أسعار","القمح مصر استيراد","الغاز مصر","البترول مصر إنتاج","الكهرباء مصر انقطاع",
"المياه مصر مشروعات","الزراعة مصر صادرات","الصناعة مصر","المنسوجات مصر صادرات","الأدوية مصر أسعار",
"الصحة مصر موازنة","التعليم مصر موازنة","الجامعات الأهلية مصر","النقل مصر مشروعات","المترو مصر تذاكر",
"السكك الحديدية مصر","الموانئ مصر","المطارات مصر","الطيران مصر","مصر للطيران خسائر"]
for t in ar_topics:
    q = urllib.parse.quote(t)
    add(f"Google News: {t}", f"https://news.google.com/rss/search?q={q}&hl=ar-EG&gl=EG&ceid=EG:ar",
        "rss","ar","gnews_ar")

# --- Google News RSS (English) ---
en_topics = ["Egypt finance ministry","Egypt taxes","Egypt budget deficit","Egypt public debt",
"Central Bank of Egypt","Egyptian pound dollar","Egypt inflation","Egypt interest rates",
"Egypt stock exchange EGX","IMF Egypt loan","Egypt subsidies","Egypt fuel prices",
"Egypt foreign investment","Egypt exports","Suez Canal revenues","Egypt remittances",
"Egypt foreign reserves","Egypt treasury bills","Egypt credit rating","Egypt real estate prices",
"Egypt economy growth","Egypt unemployment","Egypt privatization","Egypt IPO","Egypt banks",
"Egypt fintech startups","Egypt AI hackathon","ITIDA Egypt","Egypt rumors economy",
"Egypt gold prices","Egypt wheat imports","Egypt gas production","Egypt tourism revenues",
"Egypt sovereign fund","Egypt customs","Egypt VAT","Egypt property tax"]
for t in en_topics:
    q = urllib.parse.quote(t)
    add(f"Google News EN: {t}", f"https://news.google.com/rss/search?q={q}&hl=en-US&gl=US&ceid=US:en",
        "rss","en","gnews_en")

# --- Google News site-restricted (YouTube / social public mentions) ---
for site,label in [("youtube.com","YouTube"),("facebook.com","Facebook"),("x.com","X"),("tiktok.com","TikTok")]:
    for t in ["وزارة المالية","الضرائب مصر","سعر الدولار","الاقتصاد المصري"]:
        q = urllib.parse.quote(f"site:{site} {t}")
        add(f"Google News {label}: {t}", f"https://news.google.com/rss/search?q={q}&hl=ar-EG&gl=EG&ceid=EG:ar",
            "rss","ar","gnews_social")

# --- GDELT public API queries ---
for t in ["Egypt finance ministry","Egypt taxes","Egyptian pound","Egypt inflation","Egypt budget"]:
    q = urllib.parse.quote(t)
    add(f"GDELT: {t}", f"https://api.gdeltproject.org/api/v2/doc/doc?query={q}&mode=artlist&maxrecords=25&format=json",
        "gdelt","en","gdelt")

# --- Reddit public RSS ---
for sub in ["Egypt","Cairo","egyptian","personalfinance","economics","worldnews"]:
    add(f"Reddit r/{sub}", f"https://www.reddit.com/r/{sub}/.rss", "rss","en","reddit")

# --- Extra Arabic entity/topic queries ---
ar_extra = ["مصلحة الضرائب العقارية","الضرائب على الدخل مصر","ضريبة المرتبات مصر","الإعفاء الضريبي مصر",
"الحزمة الاجتماعية مصر","تكافل وكرامة","حياة كريمة تمويل","المبادرة الرئاسية مصر اقتصاد","رئيس الوزراء اقتصاد مصر",
"مصطفى مدبولي اقتصاد","حسن عبدالله البنك المركزي","محافظ البنك المركزي مصر","وزير الاستثمار مصر",
"وزير التخطيط مصر","وزير التموين مصر","وزير البترول مصر","وزير الكهرباء مصر","وزير النقل مصر",
"البنك المركزي أسعار الصرف","سعر الريال السعودي مصر","سعر اليورو مصر","سعر الجنيه الذهب","الدولار في السوق السوداء مصر",
"تعويم الجنيه","تحرير سعر الصرف مصر","الفائدة على الشهادات","شهادة 27% مصر","عائد أذون الخزانة",
"الديون الخارجية مصر","خدمة الدين مصر","إعادة هيكلة الدين مصر","مبادلة الديون مصر","ودائع الخليج مصر",
"صفقة رأس الحكمة","استثمارات السعودية مصر","استثمارات الإمارات مصر","استثمارات قطر مصر","منتدى مصر الاقتصادي",
"مؤشر مديري المشتريات مصر","القطاع الخاص مصر نشاط","القطاع غير الرسمي مصر","دمج الاقتصاد غير الرسمي",
"الشمول المالي مصر","المحافظ الإلكترونية مصر","إنستاباي مصر","الدفع الإلكتروني مصر","البريد المصري خدمات مالية"]
for t in ar_extra:
    q = urllib.parse.quote(t)
    add(f"Google News: {t}", f"https://news.google.com/rss/search?q={q}&hl=ar-EG&gl=EG&ceid=EG:ar",
        "rss","ar","gnews_ar")

# --- Bing News RSS queries ---
for t in ["وزارة المالية مصر","الضرائب مصر","سعر الدولار مصر","البنك المركزي المصري","الاقتصاد المصري","البورصة المصرية"]:
    q = urllib.parse.quote(t)
    add(f"Bing News: {t}", f"https://www.bing.com/news/search?q={q}&format=rss",
        "rss","ar","bing_news")

OUT.write_text(json.dumps(S, ensure_ascii=False, indent=1), encoding="utf-8")
from collections import Counter
print(len(S), Counter(s["category"] for s in S))
