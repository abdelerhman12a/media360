# Media 360 — ميديا ٣٦٠ (MED-04)

Evidence-first media operations prototype for the Egypt Impact Hackathon
(Ministry of Finance × MCIT × ITIDA), challenge **MED-04 Media 360**.
Built and measured 13 December 2026. Python standard library only, public
sources only, no API keys, $0 spend. Every draft requires named human
approval before publishing, with undo and an audit log.

## What it does
Monitor Egyptian news / YouTube / public social mentions → Egyptian-dialect
topic/entity/importance + sentiment triage → verify claims against a
versioned official-source evidence store with claim-level citations and
explicit abstention ("insufficient evidence") → Arabic/English drafts into
an approval queue with undo/retract + audit → impact measured with honest
denominators (rumor velocity, correction reach, time-to-response).
Edge: coordinated comment-flood detection + question/grievance triage on
official posts, and independent validation / reproducibility.

## Measured numbers (13 Dec 2026)
- 227 prior solutions analysed (118 RE-01 + 109 MED-04), mapped into one
  workflow: `docs/WORKFLOW.md`.
- Live engine run: 324 registered public sources, 243 responded;
  19,862 raw items → 17,324 unique after dedup; 25 near-duplicate
  clusters; 1,903 questions extracted for triage.
- Verification: 200 claims vs 143 official excerpts →
  19 official-text matches / 4 conflict-review / 177 insufficient evidence
  (88.5% abstention — deliberate, not a failure mode).
- 25-round quality-audit council: weighted score 5.9 → 6.9 / 10
  (`docs/COUNCIL_LOG.md`, `docs/AUDIT_SUMMARY.md`).
- Retrospective simulation on 5 documented Egyptian events
  (`docs/SIMULATION.md`); history of media monitoring OSINT since 2000
  (`docs/HISTORY_OSINT.md`).

## Corpus — honest tiers
**10,890,679 unique entries** (title + date + source + URL metadata,
deduplicated by URL fingerprint, zero synthetic rows). Entry ≠ full text.

| Tier | Definition | Count |
|---|---|---:|
| A | Real full title, dated, sourced | 6,428,920 |
| B | Slug-derived title (may be truncated) | 4,361,931 |
| C | Wayback official snapshots | 99,828 |

Relevance: Egypt/Arabic/finance-media relevant 5,949,108; general
4,941,571 explicitly labelled (~45% relevance dilution, disclosed).
The full SQLite DB is ~8 GB and is **not** in this repo (GitHub limits);
`data/corpus_sample.jsonl` is a labelled sample (≤500 rows/tier),
`data/corpus_counts_proof.json` holds live-queried counts, and the
`fetch_*.py` / `scale_*.py` scripts rebuild the corpus from public
sources. Retrieval proof: FTS "ضريبة القيمة المضافة" → 221 hits in 813 ms
at full scale (`docs/CORPUS_10M.md`).

## Run
```bash
python3 build_sources.py   # 324-source registry
python3 engine.py          # fetch + classify + verify + approval queue + dashboard
python3 campaign.py        # near-duplicate flood clusters + question triage
python3 benchmark.py       # published adversarial benchmark (synthetic, disclosed)
# open dashboard.html
```

## Docs
- `docs/PROPOSAL_STAGE1.md` — Stage 1 proposal (Arabic, paste-ready)
- `docs/PITCH.md` — pitch deck text · `docs/VIDEO_SCRIPT.md` — explainer script
- `docs/COUNCIL_VALUE_AUDIT.md` — value + use-case audit
- `EVIDENCE_AR.md` — one-page Arabic evidence summary
- `media/media360_explainer_v2.mp4` — explainer video (2:28, Arabic on-screen text)

## Limits, stated plainly
Facebook/X/TikTok are not directly fetchable without account/API access
(public mentions via Google News only). Rule-based classification is an
auditable baseline, not model accuracy. Evidence store is 143 excerpts —
deepening it is the top technical priority. No team names are claimed in
the proposal until the team is finalised.
