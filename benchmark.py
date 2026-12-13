#!/usr/bin/env python3
"""Egyptian-finance benchmark v0 (council round 8).
DISCLOSURE: handcrafted synthetic/adversarial set authored by the team to test
known failure modes (negation, numbers, dialect, Franco, sarcasm). It is NOT a
field sample and NOT a substitute for double-annotated real comments (Stage 2).
Its job: regression-test the rules and publish errors, unlike unverifiable
vendor accuracy claims."""
import json
from arabic import classify, has_negation, numbers, normalize

# (text, expected_topic_or_None, expected_sentiment, expected_flagged)
CASES = [
 ("ارتفاع التضخم في مصر", "عملة وتضخم", "negative", False),
 ("انخفاض الأسعار في الأسواق", "دعم وأسعار", "positive", False),
 ("تراجع التضخم للشهر الثالث", "عملة وتضخم", "positive", False),
 ("زيادة العجز في الموازنة", "موازنة ودين", "negative", False),
 ("لا نمو ولا تحسن في الإيرادات", None, "negative", False),
 ("ما فيش زيادة في الضرايب يا جماعة", "ضرائب", "neutral", False),
 ("مش هيزودوا الضرايب السنة دي", "ضرائب", "neutral", False),
 ("الضرايب زادت تاني يا جماعة عظمة على عظمة", "ضرائب", "negative", False),
 ("الأسعار ولعت والمرتب ما بيكفيش", "دعم وأسعار", "negative", False),
 ("حسبي الله ونعم الوكيل في الغلا", "دعم وأسعار", "negative", False),
 ("شكرا يا وزارة المالية على التسهيلات", None, "positive", True),
 ("برافو أحسنتم يا مصلحة الضرائب", "ضرائب", "positive", True),
 ("el darayeb zadet w el as3ar nar", "ضرائب", "negative", False),
 ("سكرتير الوزير يزور مصلحة الجمارك", "جمارك", "neutral", False),
 ("مرض السكري وعلاقته بالدعم النفسي", None, "neutral", False),
 ("زيتون سيناء يصدر للخارج", "تجارة وسياحة", "neutral", False),
 ("أحمد كجوك يعلن حزمة تيسيرات ضريبية جديدة", "ضرائب", "neutral", True),
 ("احمد كجوك وزير المالية في اجتماع", None, "neutral", True),
 ("حسن عبد الله محافظ البنك المركزي", "بنوك وتمويل", "neutral", False),
 ("الفوايد على الشهادات ارتفعت", "عملة وتضخم", "negative", False),
 ("شائعة رفع البنزين تنتشر على السوشيال", "دعم وأسعار", "neutral", True),
 ("نفي رسمي لشائعة إلغاء دعم الخبز", "دعم وأسعار", "neutral", True),
 ("البورصة المصرية تحقق مكاسب قياسية", "بورصة واستثمار", "positive", False),
 ("انهيار مؤشر البورصة وسط أزمة", "بورصة واستثمار", "negative", False),
 ("نمو الصادرات المصرية وزيادة تحويلات المصريين", "تجارة وسياحة", "positive", False),
 ("تراجع الاحتياطي النقدي", "عملة وتضخم", "negative", False),
 ("عدم استقرار أسعار الصرف", "عملة وتضخم", "negative", False),
 ("لم يتحسن الوضع الاقتصادي", None, "negative", False),
 ("وزارة المالية تنفي زيادة الضريبة العقارية", "عقارات وإسكان", "neutral", True),
 ("كام رسوم التقديم على الفاتورة الإلكترونية؟", "ضرائب", "neutral", False),
]
# verification adversarial pairs: (claim, evidence, must_not_support)
VERIFY_CASES = [
 ("لا زيادة في ضريبة الدخل", "زيادة في ضريبة الدخل", True),
 ("زيادة الضرائب 20 بالمئة", "زيادة الضرائب 50 بالمئة", True),
 ("إلغاء ضريبة القيمة المضافة", "فرض ضريبة القيمة المضافة", True),
 ("كجوك ينفي رفع البنزين", "كجوك يؤكد رفع البنزين", True),
 ("الضرايب هتزيد ٢٠٪", "الضرائب تزيد 20%", False),
 ("وزارة المالية تعلن تيسيرات ضريبية للممولين", "تيسيرات ضريبية جديدة للممولين من وزارة المالية", False),
]

def verdict(claim, evidence):
    """Mirror of engine v2 verification guard logic."""
    from arabic import tokens
    ct, et = set(tokens(claim)), set(tokens(evidence))
    if has_negation(claim) != has_negation(evidence):
        return "contradicted_or_review"
    cn, en = numbers(claim), numbers(evidence)
    if cn and en and cn != en:
        return "contradicted_or_review"
    for a,b in [("الغاء","فرض"),("رفع","خفض")]:
        if (a in normalize(claim) and b in normalize(evidence)) or (b in normalize(claim) and a in normalize(evidence)):
            return "contradicted_or_review"
    overlap = len(ct & et)/max(1,len(ct))
    return "supported" if overlap >= 0.5 and len(ct & et) >= 3 else "insufficient_evidence"

def main():
    topic_ok = sent_ok = flag_ok = 0; errors = []
    for text, topic, sent, flag in CASES:
        topics, ents, sentiment, imp, flagged, sarc = classify(text)
        t_ok = (topic in topics) if topic else True
        s_ok = sentiment == sent
        f_ok = flagged == flag
        topic_ok += t_ok; sent_ok += s_ok; flag_ok += f_ok
        if not (t_ok and s_ok and f_ok):
            errors.append({"text":text,"expected":[topic,sent,flag],"got":[topics,sentiment,flagged]})
    v_ok = 0; v_errors = []
    for claim, ev, must_not in VERIFY_CASES:
        v = verdict(claim, ev)
        ok = (v != "supported") if must_not else (v == "supported")
        v_ok += ok
        if not ok: v_errors.append({"claim":claim,"evidence":ev,"verdict":v})
    n = len(CASES)
    result = {"disclosure":"handcrafted synthetic/adversarial v0, not field data",
      "classification_cases":n, "topic_accuracy":round(topic_ok/n,3),
      "sentiment_accuracy":round(sent_ok/n,3), "flag_accuracy":round(flag_ok/n,3),
      "verification_cases":len(VERIFY_CASES), "verification_guard_accuracy":round(v_ok/len(VERIFY_CASES),3),
      "errors":errors, "verification_errors":v_errors}
    print(json.dumps(result, ensure_ascii=False, indent=1))
    open("benchmark_result.json","w",encoding="utf-8").write(json.dumps(result,ensure_ascii=False,indent=1))

if __name__ == "__main__":
    main()
