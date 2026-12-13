#!/usr/bin/env python3
"""Fetch publisher sitemap archive entries at scale for Media360 (10M push).

Real fetched records only; no synthetic rows. Dedup by SHA1 of lowercased
stripped URL (entries.hash PK, INSERT OR IGNORE). Polite: per-host pacing
(shared across workers), stop a host on 403/429, no keys/signups, $0.
Resumable via `done` table: leaf sitemaps marked ok/httpNNN are skipped on
re-run; index sitemaps (status 'index') are re-fetched cheaply to rediscover
children, so raising --max-subs/--max-entries deepens the same crawl.

Tier 'A' ONLY when a real news:title is present in the sitemap; otherwise
title is derived from the URL slug = Tier 'B'. Entries require a date
(news:publication_date, else date in URL, else lastmod) and title len>=12.
Category/tag/author/page/video/photo/live/topic URLs are skipped.
Writes ONLY staging_sitemaps10m.db. Never touches media360.db.
"""
import argparse, gzip, hashlib, html, io, json, random, re, sqlite3, sys, threading, time
import urllib.parse, urllib.request, urllib.error
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

BASE = Path(__file__).parent
DB = BASE / "staging_sitemaps10m.db"
LOG = BASE / "fetch_sitemaps10m.log"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36 Media360Research/1.0",
      "Accept": "application/xml,text/xml,text/plain,*/*"}

# (source_name, base_url, relevance)  relevance by outlet, per task spec.
EG, AR, GF, GE = "egypt_finance_media", "arab_finance_media", "global_finance_media", "general"
OUTLETS = [
    # --- Egypt ---
    ("Youm7 اليوم السابع", "https://www.youm7.com", EG),
    ("المصري اليوم", "https://www.almasryalyoum.com", EG),
    ("صدى البلد", "https://www.elbalad.news", EG),
    ("القاهرة 24", "https://www.cairo24.com", EG),
    ("مصراوي", "https://www.masrawy.com", EG),
    ("فيتو", "https://www.vetogate.com", EG),
    ("الدستور", "https://www.dostor.org", EG),
    ("الفجر", "https://www.elfagr.org", EG),
    ("الشروق", "https://www.shorouknews.com", EG),
    ("الوطن", "https://www.elwatannews.com", EG),
    ("الأهرام", "https://gate.ahram.org.eg", EG),
    ("Ahram Online", "https://english.ahram.org.eg", EG),
    ("Egypt Independent", "https://egyptindependent.com", EG),
    ("Daily News Egypt", "https://www.dailynewsegypt.com", EG),
    ("Mada Masr مدى مصر", "https://www.madamasr.com", EG),
    ("Enterprise", "https://enterprise.news", EG),
    ("المال", "https://almalnews.com", EG),
    ("البورصة", "https://www.alborsanews.com", EG),
    ("حابي", "https://hapijournal.com", EG),
    ("Egypt Today", "https://www.egypttoday.com", EG),
    ("أخبار اليوم", "https://akhbarelyom.com", EG),
    ("الجمهورية", "https://www.gomhuriaonline.com", EG),
    ("المساء", "https://almessa.gomhuriaonline.com", EG),
    ("روز اليوسف", "https://rosaelyoussef.com", EG),
    ("الأسبوع", "https://www.elaosboa.com", EG),
    ("الوفد", "https://alwafd.news", EG),
    ("مبتدا", "https://www.mobtada.com", EG),
    ("الدستور الأصلي", "https://www.dostor.org", EG),  # dup host, pacer-shared; dedup by hash
    ("الأهرام الاقتصادي", "https://ik.ahram.org.eg", EG),
    ("بوابة الأهرام", "https://gate.ahram.org.eg", EG),
    ("الشرق الأوسط مصر", "https://aawsat.com", AR),  # already in corpus; will dedup-skip via done? no: new DB -> SKIP below
    # --- Arab / MENA ---
    ("Al Bawaba البوابة", "https://www.albawaba.com", AR),
    ("عربي 21", "https://arabi21.com", AR),
    ("العربي الجديد", "https://www.alaraby.co.uk", AR),
    ("The New Arab", "https://www.newarab.com", AR),
    ("سكاي نيوز عربية", "https://www.skynewsarabia.com", AR),
    ("العربية", "https://www.alarabiya.net", AR),
    ("العربية English", "https://english.alarabiya.net", AR),
    ("الحدث", "https://www.alhadath.net", AR),
    ("يورونيوز عربي", "https://arabic.euronews.com", AR),
    ("DW عربي", "https://www.dw.com", AR),
    ("فرانس 24 عربي", "https://www.france24.com", AR),
    ("BBC عربي", "https://www.bbc.com", AR),
    ("الجزيرة English", "https://www.aljazeera.com", AR),
    ("الشرق Bloomberg", "https://asharqbusiness.com", AR),
    ("الشرق الأوسط الاقتصاد", "https://economy.aawsat.com", AR),
    ("مباشر", "https://www.mubasher.info", AR),
    ("أرقام", "https://www.argaam.com", AR),
    ("العين الإخبارية", "https://al-ain.com", AR),
    ("إرم نيوز", "https://www.eremnews.com", AR),
    ("الخليج", "https://www.alkhaleej.ae", AR),
    ("البيان", "https://www.albayan.ae", AR),
    ("الإمارات اليوم", "https://www.emaratalyoum.com", AR),
    ("الاتحاد", "https://www.aletihad.ae", AR),
    ("الرياض", "https://www.alriyadh.com", AR),
    ("عكاظ", "https://www.okaz.com.sa", AR),
    ("سبق", "https://sabq.org", AR),
    ("الراية", "https://www.raya.com", AR),
    ("الشرق قطر", "https://al-sharq.com", AR),
    ("الوطن قطر", "https://www.al-watan.com", AR),
    ("النهار لبنان", "https://www.annahar.com", AR),
    ("الأخبار لبنان", "https://al-akhbar.com", AR),
    ("المدن", "https://www.almodon.com", AR),
    ("القدس العربي", "https://www.alquds.co.uk", AR),
    ("رأي اليوم", "https://www.raialyoum.com", AR),
    ("هسبريس", "https://www.hespress.com", AR),
    ("اليوم 24 المغرب", "https://www.alyaoum24.com", AR),
    ("الشروق الجزائر", "https://www.echoroukonline.com", AR),
    ("الخبر الجزائر", "https://www.elkhabar.com", AR),
    ("موزاييك تونس", "https://www.mosaiquefm.net", AR),
    ("الصباح تونس", "https://www.assabah.com.tn", AR),
    ("السومرية", "https://www.alsumaria.tv", AR),
    ("رووداو", "https://www.rudaw.net", AR),
    ("الغد الأردن", "https://alghad.com", AR),
    ("عمون", "https://www.ammonnews.net", AR),
    ("المدينة نيوز", "https://www.almadenahnews.com", AR),
    ("وكالة الأنباء الأردنية بترا", "https://www.petra.gov.jo", AR),
    ("وكالة أنباء الإمارات وام", "https://www.wam.ae", AR),
    ("وكالة الأنباء السعودية واس", "https://www.spa.gov.sa", AR),
    ("وكالة الأنباء القطرية قنا", "https://www.qna.org.qa", AR),
    ("وكالة الأنباء الكويتية كونا", "https://www.kuna.net.kw", AR),
    ("وكالة أنباء البحرين بنا", "https://www.bna.bh", AR),
    ("وكالة الأنباء العمانية", "https://www.omannews.gov.om", AR),
    ("The National", "https://www.thenationalnews.com", AR),
    ("Gulf News", "https://gulfnews.com", AR),
    ("Khaleej Times", "https://www.khaleejtimes.com", AR),
    ("Arab News", "https://www.arabnews.com", AR),
    ("Saudi Gazette", "https://saudigazette.com.sa", AR),
    ("Al-Monitor", "https://www.al-monitor.com", AR),
    ("Middle East Eye", "https://www.middleeasteye.net", AR),
    ("TRT World", "https://www.trtworld.com", AR),
    ("Anadolu Agency", "https://www.aa.com.tr", AR),
    ("Daily Sabah", "https://www.dailysabah.com", AR),
    ("Hurriyet Daily News", "https://www.hurriyetdailynews.com", AR),
    ("Haaretz", "https://www.haaretz.com", AR),
    ("Jerusalem Post", "https://www.jpost.com", AR),
    ("Times of Israel", "https://www.timesofisrael.com", AR),
    # --- Global finance ---
    ("Bloomberg", "https://www.bloomberg.com", GF),
    ("Financial Times", "https://www.ft.com", GF),
    ("Wall Street Journal", "https://www.wsj.com", GF),
    ("The Economist", "https://www.economist.com", GF),
    ("Forbes", "https://www.forbes.com", GF),
    ("Fortune", "https://fortune.com", GF),
    ("MarketWatch", "https://www.marketwatch.com", GF),
    ("CNBC", "https://www.cnbc.com", GF),
    ("Investing.com", "https://www.investing.com", GF),
    ("MarketBeat", "https://www.marketbeat.com", GF),
    ("Seeking Alpha", "https://seekingalpha.com", GF),
    ("Business Insider", "https://www.businessinsider.com", GF),
    ("Reuters", "https://www.reuters.com", GF),
    ("Barron's", "https://www.barrons.com", GF),
    ("Investor's Business Daily", "https://www.investors.com", GF),
    ("Kiplinger", "https://www.kiplinger.com", GF),
    ("Motley Fool", "https://www.fool.com", GF),
    ("Zacks", "https://www.zacks.com", GF),
    ("Benzinga", "https://www.benzinga.com", GF),
    ("FXStreet", "https://www.fxstreet.com", GF),
    ("CoinDesk", "https://www.coindesk.com", GF),
    ("Decrypt", "https://decrypt.co", GF),
    ("Yahoo Finance", "https://finance.yahoo.com", GF),
    ("TheStreet", "https://www.thestreet.com", GF),
    ("Nasdaq", "https://www.nasdaq.com", GF),
    ("Morningstar", "https://www.morningstar.com", GF),
    ("Trading Economics", "https://tradingeconomics.com", GF),
    ("OilPrice", "https://oilprice.com", GF),
    ("Mining.com", "https://www.mining.com", GF),
    ("FreightWaves", "https://www.freightwaves.com", GF),
    # --- Global general ---
    ("BBC News", "https://www.bbc.co.uk", GE),
    ("Euronews", "https://www.euronews.com", GE),
    ("DW English", "https://www.dw.com", GE),
    ("France 24 English", "https://www.france24.com", GE),
    ("The Guardian", "https://www.theguardian.com", GE),
    ("New York Times", "https://www.nytimes.com", GE),
    ("Washington Post", "https://www.washingtonpost.com", GE),
    ("CNN", "https://edition.cnn.com", GE),
    ("AP News", "https://apnews.com", GE),
    ("TASS", "https://tass.com", GE),
    ("Xinhua", "https://english.news.cn", GE),
    ("South China Morning Post", "https://www.scmp.com", GE),
    ("Straits Times", "https://www.straitstimes.com", GE),
    ("Japan Times", "https://www.japantimes.co.jp", GE),
    ("The Hindu", "https://www.thehindu.com", GE),
    ("Times of India", "https://timesofindia.indiatimes.com", GE),
    ("Dawn", "https://www.dawn.com", GE),
    ("Express Tribune", "https://tribune.com.pk", GE),
    ("Le Monde", "https://www.lemonde.fr", GE),
    ("Le Figaro", "https://www.lefigaro.fr", GE),
    ("El Pais", "https://elpais.com", GE),
    ("Corriere della Sera", "https://www.corriere.it", GE),
    ("La Repubblica", "https://www.repubblica.it", GE),
    ("Der Spiegel", "https://www.spiegel.de", GE),
    ("FAZ", "https://www.faz.net", GE),
    ("NZZ", "https://www.nzz.ch", GE),
    ("De Telegraaf", "https://www.telegraaf.nl", GE),
    ("Aftonbladet", "https://www.aftonbladet.se", GE),
    ("Dagens Nyheter", "https://www.dn.se", GE),
    ("Aftenposten", "https://www.aftenposten.no", GE),
    ("Politiken", "https://politiken.dk", GE),
    ("Yle", "https://yle.fi", GE),
    ("RUV", "https://www.ruv.is", GE),
    ("Irish Times", "https://www.irishtimes.com", GE),
    ("The Independent", "https://www.independent.co.uk", GE),
    ("The Telegraph", "https://www.telegraph.co.uk", GE),
    ("The Times", "https://www.thetimes.com", GE),
    ("Evening Standard", "https://www.standard.co.uk", GE),
    ("Mirror", "https://www.mirror.co.uk", GE),
    ("Express", "https://www.express.co.uk", GE),
    ("Daily Mail", "https://www.dailymail.co.uk", GE),
    ("The Sun", "https://www.thesun.co.uk", GE),
    ("New York Post", "https://nypost.com", GE),
    ("Los Angeles Times", "https://www.latimes.com", GE),
    ("Chicago Tribune", "https://www.chicagotribune.com", GE),
    ("Boston Globe", "https://www.bostonglobe.com", GE),
    ("SF Chronicle", "https://www.sfchronicle.com", GE),
    ("The Hill", "https://thehill.com", GE),
    ("Politico", "https://www.politico.com", GE),
    ("Axios", "https://www.axios.com", GE),
    ("Vox", "https://www.vox.com", GE),
    ("Slate", "https://slate.com", GE),
    ("Salon", "https://www.salon.com", GE),
    ("HuffPost", "https://www.huffpost.com", GE),
    ("BuzzFeed News", "https://www.buzzfeednews.com", GE),
    ("ProPublica", "https://www.propublica.org", GE),
    ("The Intercept", "https://theintercept.com", GE),
    ("Foreign Policy", "https://foreignpolicy.com", GE),
    ("The Atlantic", "https://www.theatlantic.com", GE),
    ("New Yorker", "https://www.newyorker.com", GE),
    ("Wired", "https://www.wired.com", GE),
    ("TechCrunch", "https://techcrunch.com", GE),
    ("The Verge", "https://www.theverge.com", GE),
    ("Ars Technica", "https://arstechnica.com", GE),
    ("NBC News", "https://www.nbcnews.com", GE),
    ("ABC News", "https://abcnews.go.com", GE),
    ("CBS News", "https://www.cbsnews.com", GE),
    ("USA Today", "https://www.usatoday.com", GE),
    ("Fox News", "https://www.foxnews.com", GE),
    ("Newsweek", "https://www.newsweek.com", GE),
    ("Time", "https://time.com", GE),
    ("Daily Beast", "https://www.thedailybeast.com", GE),
    ("CBC", "https://www.cbc.ca", GE),
    ("Globe and Mail", "https://www.theglobeandmail.com", GE),
    ("Toronto Star", "https://www.thestar.com", GE),
    ("ABC Australia", "https://www.abc.net.au", GE),
    ("Sydney Morning Herald", "https://www.smh.com.au", GE),
    ("NZ Herald", "https://www.nzherald.co.nz", GE),
    ("RNZ", "https://www.rnz.co.nz", GE),
    ("Channel News Asia", "https://www.channelnewsasia.com", GE),
    ("Bangkok Post", "https://www.bangkokpost.com", GE),
    ("Jakarta Post", "https://www.thejakartapost.com", GE),
    ("Philstar", "https://www.philstar.com", GE),
    ("Inquirer", "https://www.inquirer.net", GE),
    ("Korea Herald", "https://www.koreaherald.com", GE),
    ("Korea Times", "https://www.koreatimes.co.kr", GE),
    ("Taipei Times", "https://www.taipeitimes.com", GE),
    ("Asahi Shimbun", "https://www.asahi.com", GE),
    ("Mainichi", "https://mainichi.jp", GE),
    ("El Universal Mexico", "https://www.eluniversal.com.mx", GE),
    ("Clarin", "https://www.clarin.com", GE),
    ("La Nacion Argentina", "https://www.lanacion.com.ar", GE),
    ("Folha de S.Paulo", "https://www.folha.uol.com.br", GE),
    ("O Globo", "https://oglobo.globo.com", GE),
    ("El Tiempo", "https://www.eltiempo.com", GE),
    ("La Tercera", "https://www.latercera.com", GE),
    ("Al Jazeera Balkans", "https://balkans.aljazeera.net", GE),
    ("Radio Free Europe", "https://www.rferl.org", GE),
    ("Voice of America", "https://www.voanews.com", GE),
    ("Deutsche Welle Hausa", "https://www.dw.com", GE),
]
# Hosts already fully in corpus: never redo (task). aljazeera.net allowed but
# handled only with --aljazeera flag (fin-filtered completion).
SKIP_HOSTS = {"amwalalghad.com", "cnbcarabia.com", "aleqt.com", "invest-gate.me",
              "zawya.com", "aawsat.com", "independentarabia.com", "arabic.rt.com"}
OUTLETS = [o for o in OUTLETS if urllib.parse.urlparse(o[1]).hostname.replace("www.", "") not in SKIP_HOSTS]
# de-dup exact (name,base); keep same-host different-name only once per base+relevance
_seen = set(); _ded = []
for o in OUTLETS:
    k = o[1]  # one crawl per base URL; first relevance/name wins
    if k in _seen: continue
    _seen.add(k); _ded.append(o)
OUTLETS = _ded

FIN_KW = ["اقتصاد", "مالي", "ضريب", "بنك", "جنيه", "دولار", "تضخم", "بورص", "استثمار",
          "تجارة", "نفط", "أسعار", "ميزانية", "دين", "قرض", "فائدة", "عملة", "ذهب",
          "عقار", "شركات", "أرباح", "خسائر", "صادرات", "واردات", "جمارك", "معاش",
          "رواتب", "أجور", "دعم", "محروقات", "كهرباء", "غاز", "قمح", "سياحة"]
BAD_SEG = {"category", "tag", "tags", "author", "authors", "page", "video", "videos",
           "photo", "photos", "live", "topic", "topics", "search", "login", "signup",
           "subscribe", "newsletter", "podcast", "podcasts", "gallery", "slideshow"}
BAD_SUB = ("category-sitemap", "tag-sitemap", "author-sitemap", "page-sitemap",
           "video-sitemap", "image-sitemap", "sitemap-video", "sitemap-image",
           "sitemap-category", "sitemap-tag", "sitemap-author", "sitemap-page",
           "/category/", "/tag/", "/author/")

# ---------- per-host pacing (shared across workers) ----------
_pace_lock = threading.Lock(); _pace = {}
DELAY = 0.25
def pace(host):
    with _pace_lock:
        lk, last = _pace.get(host, (threading.Lock(), 0.0))
        _pace[host] = (lk, last)
    with lk:
        now = time.time()
        with _pace_lock:
            last = _pace[host][1]
        wait = last + DELAY - now
        if wait > 0:
            time.sleep(wait)
        with _pace_lock:
            _pace[host] = (lk, time.time())

class HostStop(Exception):
    def __init__(self, code): self.code = code

def fetch(url, timeout=30, max_bytes=80_000_000):
    """Return (data_bytes, final_url, status). Raise HostStop on 403/429."""
    host = urllib.parse.urlparse(url).hostname or ""
    pace(host)
    req = urllib.request.Request(url, headers=UA)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = r.read(max_bytes)
            final = r.geturl(); status = r.status
            enc = (r.headers.get("Content-Encoding") or "").lower()
    except urllib.error.HTTPError as e:
        if e.code in (403, 429):
            raise HostStop(e.code)
        raise
    if data[:2] == b"\x1f\x8b" or "gzip" in enc:
        try: data = gzip.decompress(data)
        except Exception: pass
    return data, final, status

# ---------- parsing ----------
def _local(tag): return tag.rsplit("}", 1)[-1] if "}" in tag else tag

def parse_sitemap(data):
    """Return (sub_urls, [(loc,lastmod,news_title,news_date),...])."""
    subs, urls = [], []
    try:
        ctx = ET.iterparse(io.BytesIO(data), events=("end",))
        cur = None; in_news = False
        for _ev, el in ctx:
            ln = _local(el.tag)
            if ln in ("sitemap", "url"):
                cur = {"kind": ln, "loc": "", "lastmod": "", "title": "", "ndate": ""}
                # children already parsed as separate end events BEFORE parent;
                # so instead read directly from element subtree here.
                for ch in el.iter():
                    cl = _local(ch.tag)
                    txt = (ch.text or "").strip()
                    if not txt: continue
                    if cl == "loc" and not cur["loc"]: cur["loc"] = txt
                    elif cl == "lastmod": cur["lastmod"] = txt
                    elif cl == "title" and "news" in ch.tag: cur["title"] = txt
                    elif cl == "publication_date": cur["ndate"] = txt
                if cur["loc"]:
                    if ln == "sitemap": subs.append(cur["loc"])
                    else: urls.append((cur["loc"], cur["lastmod"], cur["title"], cur["ndate"]))
                el.clear()
        return subs, urls
    except ET.ParseError:
        return parse_sitemap_regex(data)

_RE_URL = re.compile(r"<url>(.*?)</url>", re.S)
_RE_SM = re.compile(r"<sitemap>(.*?)</sitemap>", re.S)
def _tag(block, name):
    m = re.search(rf"<(?:\w+:)?{name}>(.*?)</(?:\w+:)?{name}>", block, re.S)
    if not m: return ""
    t = m.group(1).strip()
    t = re.sub(r"^<!\[CDATA\[(.*)\]\]>$", r"\1", t, flags=re.S).strip()
    return html.unescape(t)

def parse_sitemap_regex(data):
    text = data.decode("utf-8", "replace")
    subs = [_tag(b, "loc") for b in _RE_SM.findall(text)]
    urls = []
    for b in _RE_URL.findall(text):
        loc = _tag(b, "loc")
        if loc:
            urls.append((loc, _tag(b, "lastmod"), _tag(b, "title"), _tag(b, "publication_date")))
    return [s for s in subs if s], urls

# ---------- entry derivation ----------
def title_from_url(url):
    path = urllib.parse.urlparse(url).path.rstrip("/")
    segs = [urllib.parse.unquote(s) for s in path.split("/") if s]
    for seg in reversed(segs):
        s = re.sub(r"\.(html?|php|aspx|jsp|shtml)$", "", seg, flags=re.I)
        s = re.sub(r"[-_]\d{5,}$", "", s)          # trailing article id
        s = re.sub(r"^\d{5,}[-_]", "", s)
        title = re.sub(r"\s+", " ", s.replace("-", " ").replace("_", " ")).strip()
        if len(title) >= 12 and not re.fullmatch(r"[\d\s]+", title):
            # avoid taking a section name when last seg was numeric id:
            if seg is not segs[-1] and len(title.split()) < 3:
                continue
            return title
    return ""

def valid_date(s):
    if not s: return None
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", s)
    if not m: return None
    y, mo, d = map(int, m.groups())
    if 1990 <= y <= 2026 and 1 <= mo <= 12 and 1 <= d <= 31:
        return f"{y:04d}-{mo:02d}-{d:02d}"
    return None

def date_from_url(url):
    m = re.search(r"/(20\d\d)/(\d{1,2})/(\d{1,2})(?:/|$)", url)
    if m: return valid_date(f"{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}")
    m = re.search(r"/(20\d\d)(\d\d)(\d\d)(?:[-/]|$)", url)
    if m: return valid_date(f"{m.group(1)}-{m.group(2)}-{m.group(3)}")
    m = re.search(r"/(20\d\d)-(\d{2})-(\d{2})(?:[-/]|$)", url)
    if m: return valid_date(m.group(0).strip("/"))
    return None

def article_like(url):
    path = urllib.parse.urlparse(url).path.lower()
    segs = set(s for s in path.split("/") if s)
    if segs & BAD_SEG: return False
    if path in ("", "/"): return False
    return True

def h(link): return hashlib.sha1(link.strip().lower().encode()).hexdigest()

# ---------- DB (single writer lock) ----------
_db_lock = threading.Lock()
_con = None
_done_cache = {}
def db_init():
    global _con
    _con = sqlite3.connect(DB, timeout=120, check_same_thread=False)
    _con.execute("PRAGMA journal_mode=WAL")
    _con.execute("PRAGMA synchronous=NORMAL")
    _con.execute("""CREATE TABLE IF NOT EXISTS entries(
        hash TEXT PRIMARY KEY, source_name TEXT, source_type TEXT, title TEXT,
        link TEXT, published TEXT, fetched_at TEXT, tier TEXT, relevance TEXT,
        snippet TEXT)""")
    _con.execute("CREATE TABLE IF NOT EXISTS done(url TEXT PRIMARY KEY, n INTEGER, status TEXT)")
    _con.commit()
    _done_cache.update(dict(_con.execute("SELECT url,status FROM done")))
    return _con

def done_status(url):
    return _done_cache.get(url)

def mark_done(url, n, status):
    _done_cache[url] = status
    with _db_lock:
        _con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (url, n, status))
        _con.commit()

def insert_rows(rows):
    """rows: (name,title,link,pub,tier,relevance). Return inserted count."""
    if not rows: return 0
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    data = [(h(r[2]), r[0], "sitemap_archive", r[1][:500], r[2], r[3], now, r[4], r[5], "")
            for r in rows]
    with _db_lock:
        before = _con.total_changes
        _con.executemany("INSERT OR IGNORE INTO entries VALUES(?,?,?,?,?,?,?,?,?,?)", data)
        _con.commit()
        return _con.total_changes - before

# ---------- crawl one outlet ----------
COMMON = ["/sitemap.xml", "/sitemap_index.xml", "/news-sitemap.xml",
          "/sitemap-news.xml", "/news/sitemap.xml", "/sitemaps/sitemap.xml",
          "/sitemap-index.xml", "/sitemap/sitemap.xml"]

def stride_pick(items, cap):
    if cap <= 0 or len(items) <= cap: return list(items)
    step = len(items) / cap
    return [items[int(i * step)] for i in range(cap)]

def crawl(name, base, relevance, max_subs, max_entries, fin_filter=False):
    t0 = time.time()
    st = {"name": name, "base": base, "relevance": relevance, "requests": 0,
          "bytes": 0, "subs_fetched": 0, "subs_seen": 0, "urls_seen": 0,
          "kept": 0, "inserted": 0, "tierA": 0, "failures": [], "stopped": None}
    host = urllib.parse.urlparse(base).hostname
    seeds = []
    # 1) robots.txt Sitemap lines
    try:
        st["requests"] += 1
        data, _f, _s = fetch(base + "/robots.txt", timeout=15)
        st["bytes"] += len(data)
        for line in data.decode("utf-8", "replace").splitlines():
            m = re.match(r"(?i)\s*sitemap\s*:\s*(\S+)", line)
            if m: seeds.append(m.group(1).strip())
    except HostStop as e:
        st["stopped"] = f"http{e.code} at robots"; st["secs"] = round(time.time()-t0, 1)
        return st
    except Exception as e:
        st["failures"].append(f"robots: {str(e)[:80]}")
    # 2) common paths (archive index often not in robots)
    common = COMMON[:2] if seeds else COMMON
    common_seeds = set()
    for p in common:
        u = base + p
        if u not in seeds:
            seeds.append(u); common_seeds.add(u)
    # BFS over sitemap urls; seeds first, then discovered subs (stride-sampled)
    queue = list(dict.fromkeys(seeds[:60]))
    consec_err = 0
    seen_sm = set(queue)
    budget_subs = max_subs
    while queue:
        if st["subs_fetched"] >= budget_subs:
            st["stopped"] = st["stopped"] or "sub_cap"; break
        if st["kept"] >= max_entries:
            st["stopped"] = st["stopped"] or "entry_cap"; break
        url = queue.pop(0)
        prev = done_status(url)
        is_seed = url in seeds
        if prev and prev.startswith("ok") and not is_seed:
            continue  # leaf already done in earlier run
        if prev and prev.startswith("http") and not is_seed:
            continue
        try:
            st["requests"] += 1
            data, final, _s = fetch(url, timeout=35)
            st["bytes"] += len(data)
        except HostStop as e:
            st["stopped"] = f"http{e.code} stop-host at {url[:90]}"
            mark_done(url, 0, f"http{e.code}")
            break
        except Exception as e:
            code = getattr(e, "code", None)
            st["failures"].append(f"{url[:90]}: {str(e)[:70]}")
            if not is_seed:
                mark_done(url, 0, f"http{code}" if code else "error")
                consec_err += 1
                if consec_err >= 10:
                    st["stopped"] = "consecutive_errors_abort"; break
            continue
        if b"<" not in data[:200] and b"sitemap" not in data[:2000].lower() and b"<url" not in data[:2000]:
            # HTML error page / redirect to homepage etc.
            if not is_seed: mark_done(url, 0, "not_xml")
            continue
        try:
            subs, urls = parse_sitemap(data)
        except Exception as e:
            st["failures"].append(f"parse {url[:80]}: {str(e)[:60]}")
            if not is_seed: mark_done(url, 0, "parse_error")
            continue
        if subs:
            st["subs_seen"] += len(subs)
            mark_done(url, len(subs), "index")
            subs = [s for s in subs if not any(b in s.lower() for b in BAD_SUB)]
            # same-host only (avoid wandering to other domains), allow subdomains
            subs = [s for s in subs if (urllib.parse.urlparse(s).hostname or "").endswith(
                ".".join(host.split(".")[-2:]))]
            if len(subs) >= 20 and common_seeds:
                queue[:] = [q for q in queue if q not in common_seeds]
                common_seeds = set()
            fresh = [s for s in subs if s not in seen_sm
                     and not str(done_status(s) or "").startswith(("ok", "http"))]
            pick = stride_pick(fresh, budget_subs)
            random.Random(host + str(len(fresh))).shuffle(pick)  # partial fetch = temporal sample
            for s in pick:
                seen_sm.add(s); queue.append(s)
            continue
        if urls:
            st["subs_fetched"] += 1
            st["urls_seen"] += len(urls)
            rows = []
            for loc, lm, ntitle, ndate in urls:
                loc = loc.strip()
                if not loc.startswith("http") or not article_like(loc): continue
                if ntitle and len(ntitle.strip()) >= 12:
                    title, tier = html.unescape(ntitle.strip()), "A"
                else:
                    title, tier = title_from_url(loc), "B"
                    if len(title) < 12: continue
                if fin_filter and not any(k in title for k in FIN_KW): continue
                pub = valid_date(ndate) or date_from_url(loc) or valid_date(lm)
                if not pub: continue
                rows.append((name, title, loc, pub, tier, relevance))
                if tier == "A": st["tierA"] += 1
            ins = insert_rows(rows)
            st["kept"] += len(rows); st["inserted"] += ins
            mark_done(url, len(rows), "ok")
            consec_err = 0
            if st["kept"] == 0 and st["urls_seen"] >= 50000:
                st["stopped"] = "zero_yield_abort"; break
        else:
            if not is_seed: mark_done(url, 0, "empty")
    st["secs"] = round(time.time() - t0, 1)
    st["failures"] = st["failures"][:8]
    return st

def main():
    global DELAY
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-subs", type=int, default=150)
    ap.add_argument("--max-entries", type=int, default=200000)
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--delay", type=float, default=0.25)
    ap.add_argument("--only", default="")
    ap.add_argument("--reverse-order", action="store_true",
                    help="crawl general/global-finance outlets first")
    ap.add_argument("--skip-capped", type=int, default=0,
                    help="skip outlets already having >=N entries in DB")
    ap.add_argument("--aljazeera", action="store_true",
                    help="also crawl aljazeera.net fin-filtered (completion)")
    args = ap.parse_args()
    DELAY = args.delay
    db_init()
    outlets = list(OUTLETS)
    if args.aljazeera:
        outlets.append(("الجزيرة", "https://www.aljazeera.net", AR))
    if args.only:
        outlets = [o for o in outlets if args.only.lower() in o[0].lower()
                   or args.only.lower() in o[1].lower()]
    if args.reverse_order:
        rank = {"global_finance_media": 0, "arab_finance_media": 1,
                "egypt_finance_media": 2, "general": 3}
        outlets.sort(key=lambda o: rank[o[2]])
    if args.skip_capped:
        with _db_lock:
            counts = dict(_con.execute(
                "SELECT source_name,COUNT(*) FROM entries GROUP BY 1"))
        before = len(outlets)
        outlets = [o for o in outlets if counts.get(o[0], 0) < args.skip_capped]
        print(f"skip-capped>={args.skip_capped}: {before}->{len(outlets)} outlets", flush=True)
    print(f"outlets={len(outlets)} max_subs={args.max_subs} max_entries={args.max_entries} "
          f"workers={args.workers} delay={DELAY}", flush=True)
    t0 = time.time(); results = []
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(crawl, n, b, r, args.max_subs, args.max_entries,
                          fin_filter=(b == "https://www.aljazeera.net")): n
                for n, b, r in outlets}
        for fut in as_completed(futs):
            try:
                st = fut.result()
            except Exception as e:
                st = {"name": futs[fut], "kept": 0, "inserted": 0,
                      "failures": [f"crawl crash: {str(e)[:120]}"]}
            results.append(st)
            line = json.dumps(st, ensure_ascii=False)
            print(line, flush=True)
            with open(LOG, "a", encoding="utf-8") as f:
                f.write(line + "\n")
    with _db_lock:
        total = _con.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
        by_tier = dict(_con.execute("SELECT tier,COUNT(*) FROM entries GROUP BY 1"))
        by_rel = dict(_con.execute("SELECT relevance,COUNT(*) FROM entries GROUP BY 1"))
    summary = {"run_secs": round(time.time()-t0, 1), "outlets": len(outlets),
               "inserted_this_run": sum(r.get("inserted", 0) for r in results),
               "kept_this_run": sum(r.get("kept", 0) for r in results),
               "bytes_this_run": sum(r.get("bytes", 0) for r in results),
               "requests_this_run": sum(r.get("requests", 0) for r in results),
               "db_total": total, "by_tier": by_tier, "by_relevance": by_rel,
               "zero_yield": [r["name"] for r in results if not r.get("kept")],
               "stopped_403_429": [r["name"] for r in results
                                   if str(r.get("stopped", "")).startswith("http4")]}
    print("SUMMARY " + json.dumps(summary, ensure_ascii=False), flush=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write("SUMMARY " + json.dumps(summary, ensure_ascii=False) + "\n")

if __name__ == "__main__":
    main()
