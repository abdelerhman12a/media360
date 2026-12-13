#!/usr/bin/env python3
"""Retrospective simulation for Media 360 (MED-04).

Replays documented historic Egyptian finance/media rumor & campaign events
through the REAL pipeline modules (arabic.classify, campaign.cluster,
verification guards mirrored from engine.py/benchmark.py) in time order.

Honesty contract:
- Event corpora live in simulation_events.json. Every item is labeled
  provenance = "documented" (public source, URL given) or "synthetic"
  (augmentation based on documented patterns, generated here with a seed).
- Evidence store is AS-OF each simulated moment: official statements only
  become available at their documented publication time. No future knowledge.
- Polling is simulated: the engine "sees" items at the next poll tick after
  publication (default 15 min), so time-to-detect includes polling latency.
- Human approval latency is a stated parameter, not a measured fact.
- Outputs: simulation_results.json + printed summary. SIMULATION.md is the
  human report; numbers there must match this output.
"""
import json, random, statistics
from datetime import datetime, timedelta
from pathlib import Path

from arabic import classify, has_negation, numbers, normalize, tokens
from campaign import cluster, questions

ROOT = Path(__file__).parent
POLL_MIN = 15          # simulated ingestion poll interval
APPROVAL_MIN = 30      # assumed human review latency (parameter, not measured)
DRAFT_MIN = 5          # assumed draft preparation time (parameter)


def parse_ts(s):
    return datetime.fromisoformat(s)


def verdict(claim, evidence_texts):
    """Verification vs as-of evidence store. Mirrors engine.py guards:
    negation/number mismatch can never be 'supported'."""
    ct = set(tokens(claim))
    best = (0.0, None)
    for ev in evidence_texts:
        et = set(tokens(ev["text"]))
        if not ct or not et:
            continue
        score = len(ct & et) / len(ct)
        if score > best[0]:
            best = (score, ev)
    score, ev = best
    if ev is None or score < 0.35:
        return "insufficient_evidence", round(score, 3), None
    if has_negation(claim) != has_negation(ev["text"]):
        return "contradicted_or_needs_review", round(score, 3), ev
    cn, en = numbers(claim), numbers(ev["text"])
    if cn and en and cn != en:
        return "contradicted_or_needs_review", round(score, 3), ev
    if score >= 0.5 and len(ct & set(tokens(ev["text"]))) >= 3:
        return "official_text_overlap_found", round(score, 3), ev
    return "insufficient_evidence", round(score, 3), ev


def expand_synthetic(event):
    """Generate labeled synthetic items from documented patterns in the event
    definition (templates + counts + time window). Deterministic seed."""
    rng = random.Random(event["id"])
    items = []
    for spec in event.get("synthetic", []):
        start, end = parse_ts(spec["from"]), parse_ts(spec["to"])
        span = (end - start).total_seconds()
        for i in range(spec["count"]):
            # front-loaded arrival (rumor floods peak early): beta-ish via min of two uniforms
            frac = min(rng.random(), rng.random()) if spec.get("front_loaded") else rng.random()
            ts = start + timedelta(seconds=span * frac)
            text = rng.choice(spec["templates"])
            items.append({
                "ts": ts.isoformat(), "text": text,
                "source": spec.get("source", "synthetic"),
                "kind": spec.get("kind", "post"),
                "provenance": "synthetic",
            })
    return items


def simulate_event(event):
    items = []
    for it in event["items"]:
        it = dict(it); it.setdefault("provenance", "documented"); items.append(it)
    items += expand_synthetic(event)
    items.sort(key=lambda x: x["ts"])
    evidence = sorted(event.get("evidence", []), key=lambda e: e["ts"])
    claim = event["claim_text"]

    seen, timeline = [], []
    first_seen = first_flagged = first_cluster = first_question = None
    verify_at_first_flag = None
    poll = timedelta(minutes=POLL_MIN)

    for it in items:
        ts = parse_ts(it["ts"])
        seen_at = ts + poll  # next poll tick (upper bound of polling latency)
        topics, ents, sentiment, importance, flagged, sarc = classify(it["text"])
        it["_seen_at"] = seen_at; it["_flagged"] = flagged
        it["_topics"] = topics; it["_importance"] = importance
        seen.append(it)
        if first_seen is None and it["kind"] in ("post", "comment", "news"):
            first_seen = seen_at
        if flagged and first_flagged is None:
            first_flagged = seen_at
            asof = [e for e in evidence if parse_ts(e["ts"]) <= seen_at]
            verify_at_first_flag = verdict(claim, asof)
        # cluster check at flood-relevant checkpoints (every 50 items + end)
        if len(seen) % 50 == 0 or it is items[-1]:
            rows = [(i, x["text"], x["source"]) for i, x in enumerate(seen)]
            clusters, _, _ = cluster(rows)
            big = [c for c in clusters if len(c) >= 10]
            if big and first_cluster is None:
                first_cluster = (seen_at, len(big[0]), len(clusters))
            qs = questions(rows)
            if qs and first_question is None:
                first_question = seen_at

    rows = [(i, x["text"], x["source"]) for i, x in enumerate(seen)]
    clusters, compared, hashed = cluster(rows)
    qs = questions(rows)
    in_clusters = sum(len(c) for c in clusters)

    # verification at three moments: first flag, just before official response, after it
    official_ts = parse_ts(event["official_response_ts"]) if event.get("official_response_ts") else None
    moments = {}
    if first_flagged:
        moments["at_first_flag"] = verdict(claim, [e for e in evidence if parse_ts(e["ts"]) <= first_flagged])[0]
    if official_ts:
        moments["just_before_official"] = verdict(
            claim, [e for e in evidence if parse_ts(e["ts"]) < official_ts])[0]
        moments["after_official"] = verdict(
            claim, [e for e in evidence if parse_ts(e["ts"]) <= official_ts + timedelta(hours=1)])[0]

    # simulated response chain: detect -> verify/escalate -> draft -> approve
    sim_response = None
    if first_flagged:
        sim_response = first_flagged + timedelta(minutes=DRAFT_MIN + APPROVAL_MIN)

    # rumor velocity: peak items/hour in any rolling 60-min window
    times = sorted(parse_ts(x["ts"]) for x in items)
    peak = 0; j = 0
    for i, t in enumerate(times):
        while (t - times[j]).total_seconds() > 3600: j += 1
        peak = max(peak, i - j + 1)

    def mins(a, b):
        return round((a - b).total_seconds() / 60, 1) if a and b else None

    start = parse_ts(items[0]["ts"]) if items else None
    result = {
        "event_id": event["id"], "title": event["title"],
        "items_total": len(items),
        "items_documented": sum(1 for x in items if x["provenance"] == "documented"),
        "items_synthetic": sum(1 for x in items if x["provenance"] == "synthetic"),
        "flagged": sum(1 for x in seen if x["_flagged"]),
        "clusters_min3": len(clusters), "items_in_clusters": in_clusters,
        "largest_cluster": len(clusters[0]) if clusters else 0,
        "cluster_share_pct": round(100 * in_clusters / max(1, len(items)), 2),
        "questions_extracted": len(qs), "peak_items_per_hour": peak,
        "time_to_first_seen_min": mins(first_seen, start),
        "time_to_first_flag_min": mins(first_flagged, start),
        "time_to_cluster_detect_min": mins(first_cluster[0], start) if first_cluster else None,
        "cluster_size_at_detect": first_cluster[1] if first_cluster else None,
        "verify_moments": moments,
        "official_response_ts": event.get("official_response_ts"),
        "actual_response_lag_min": mins(official_ts, start),
        "simulated_draft_approved_lag_min": mins(sim_response, start),
        "assumptions": {"poll_min": POLL_MIN, "draft_min": DRAFT_MIN,
                        "approval_min_assumed": APPROVAL_MIN},
    }
    return result


def main():
    data = json.loads((ROOT / "simulation_events.json").read_text(encoding="utf-8"))
    results = [simulate_event(e) for e in data["events"]]
    out = {"generated": "retrospective simulation; synthetic items labeled per event",
           "events": results}
    (ROOT / "simulation_results.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    for r in results:
        print(json.dumps(r, ensure_ascii=False))


if __name__ == "__main__":
    main()
