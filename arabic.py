#!/usr/bin/env python3
"""Shared Arabic normalization + dialect-aware classification (council rounds 4-7).
Transparent rules, auditable. Negation and numbers are first-class tokens."""
import re

DIACRITICS = re.compile(r"[ً-ٰٟـ]")
DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")
LETTERS = str.maketrans("إأآةىؤئ", "اااهيوي")
FRANCO = {"darayeb":"ضرائب","dariba":"ضريبه","as3ar":"اسعار","ghala":"غلاء","fein":"فين",
 "ezay":"ازاي","emta":"امتى","kam":"كام","mash":"مش","mfish":"مفيش","tax":"ضرائب","vat":"قيمه مضافه"}
NEG = {"لا","لم","لن","ما","مش","مفيش","غير","عدم","بدون","ينفي","نفي","نفت","انكار","يكذب","كذب"}
ANTONYM_PAIRS = [("رفع","خفض"),("زياده","خفض"),("الغاء","فرض"),("يؤكد","ينفي"),("تاكيد","نفي")]

def normalize(s):
    s = (s or "").translate(DIGITS)
    s = DIACRITICS.sub("", s)
    s = s.translate(LETTERS).lower()
    s = re.sub(r"(.)\1{2,}", r"\1\1", s)          # elongation غااالي -> غاالي
    return s

def tokens(s, keep_neg=True, keep_numbers=True):
    s = normalize(s)
    out = []
    for w in re.findall(r"[a-z]+|[\u0621-\u064A]+|\d+(?:\.\d+)?%?", s):
        w = FRANCO.get(w, w)
        if w in NEG:
            if keep_neg: out.append(w)
            continue
        if w[0].isdigit():
            if keep_numbers: out.append(w.rstrip('%'))
            continue
        if len(w) > 2: out.append(w)
    return out

def has_negation(s):
    t = normalize(s)
    if re.search(r"\bما\s*\S+ش\b", t): return True   # Egyptian circumfix ما...ش
    return any(w in NEG for w in re.findall(r"[\u0621-\u064A]+", t))

def numbers(s):
    return set(re.findall(r"\d+(?:\.\d+)?", normalize(s)))

# ---- topics with dialect aliases; word-ish matching on normalized text ----
TOPICS = {
 "ضرائب": ["ضريب","ضرايب","الممولين","الفاتوره الالكترونيه","قيمه مضافه","تهرب","تيسيرات","تسهيلات ضريبيه"],
 "جمارك": ["جمارك","جمرك","تعريفه جمركيه","الافراج الجمركي"],
 "موازنة ودين": ["موازنه","عجز","دين عام","اذون خزانه","سندات","خدمه الدين","فائض اولي"],
 "عملة وتضخم": ["دولار","جنيه","تضخم","سعر الصرف","تعويم","احتياطي","اسعار الفائده","فوايد","فائده"],
 "بورصة واستثمار": ["بورصه","اسهم","مؤشر","طروحات","استثمار","خصخصه","صندوق مصر السيادي"],
 "دعم وأسعار": ["دعم الخبز","دعم التموين","اسعار","بنزين","كهربا","كهرباء","تموين","رغيف","غلاء","الغلا","اسعار السلع","مرتبات","معاشات"],
 "بنوك وتمويل": ["بنك","بنوك","شهادات","قروض","شمول مالي","انستاباي","محافظ الكترونيه"],
 "تجارة وسياحة": ["صادرات","واردات","قناه السويس","سياحه","تحويلات المصريين","ميزان تجاري"],
 "عقارات وإسكان": ["عقارات","عقاريه","اسكان","عاصمه اداريه","ضريبه عقاريه","تمويل عقاري"],
 "تكنولوجيا وذكاء اصطناعي": ["ذكاء اصطناعي","هاكاثون","ايتدا","تحول رقمي","شركات ناشئه","تكنولوجيا ماليه"],
 "ادعاءات وتوضيح": ["شائعه","شائعات","اشاعه","نفي","متداول","توضيح رسمي","حقيقه الخبر"],
}
ENTITIES = ["وزاره الماليه","وزير الماليه","احمد كجوك","كجوك","مصلحه الضرائب","مصلحه الضرايب","مصلحه الجمارك",
 "البنك المركزي","حسن عبد الله","حسن عبدالله","البورصه المصريه","صندوق النقد","مجلس الوزراء","مصطفي مدبولي",
 "وزاره التموين","وزاره البترول","وزاره الكهرباء","وزاره الاتصالات","ايتدا","الرقابه الماليه","صندوق مصر السيادي","هيئه قناه السويس"]
FLAG_TERMS = ["وزاره الماليه","وزير الماليه","كجوك","مصلحه الضرائب","مصلحه الضرايب","تيسيرات ضريبيه","شائعه","شائعات","اشاعه"]
# aspect sentiment: movement x object valence
UP = ["ارتفاع","ارتفعت","زياده","نمو","صعود","زادت","ولعت","نار"]
DOWN = ["انخفاض","تراجع","هبوط","نزلت","قلت"]
BAD_UP = ["تضخم","عجز","اسعار","بطاله","دين","غلاء","فوائد","فائده"]
GOOD_UP = ["احتياطي","نمو","صادرات","سياحه","تحويلات","استثمار","فائض"]
POS_PHRASES = ["تحسن","نجاح","مكاسب","انتعاش","انجاز","استقرار","شكرا","برافو","تسلم","الله ينور","الحمد لله","احسنتم"]
NEG_PHRASES = ["ازمه","خسائر","انهيار","ركود","تدهور","شكاوي","غضب","مظلومين","حرام عليكم","حسبي الله","ما بيكفيش","مبيكفيش","تعبانه","كفايه"]
SARCASM = ["عظمه علي عظمه","يا سلام","رخيصه اوي"]

def sentiment_score(text):
    t = normalize(text)
    score = 0
    for p in POS_PHRASES: score += t.count(normalize(p))
    for p in NEG_PHRASES: score -= t.count(normalize(p))
    for mv, sign in [(UP,1),(DOWN,-1)]:
        for m in mv:
            if normalize(m) in t:
                if any(normalize(o) in t for o in BAD_UP): score -= sign
                elif any(normalize(o) in t for o in GOOD_UP): score += sign
    if has_negation(text) and score > 0: score = -score
    return score

def classify(title, summary=""):
    raw = f"{title} {summary}"
    raw = " ".join(FRANCO.get(w,w) for w in raw.split())
    text = normalize(raw)
    topics = [t for t,kws in TOPICS.items() if any(normalize(k) in text for k in kws)]
    entities = [e for e in ENTITIES if normalize(e) in text]
    sc = sentiment_score(raw)
    if any(normalize(s) in text for s in SARCASM): sc = -1
    sentiment = "positive" if sc>0 else "negative" if sc<0 else "neutral"
    flagged = any(normalize(f) in text for f in FLAG_TERMS)
    importance = min(5, 1 + min(2,len(entities)) + (2 if flagged else 0) + (1 if "شائ" in text or "اشاع" in text else 0))
    sarcasm = any(normalize(s) in text for s in SARCASM)
    return topics, entities, sentiment, importance, flagged, sarcasm
