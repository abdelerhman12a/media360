# CORPUS_10M — Media 360 corpus scaling to 10M+ entries (measured 2026-12-13)

## Headline (tier-honest)

- **Total unique entries: 10,890,679** — the 10M total target is reached.
- **Tier A (high quality, real full title): 6,428,920** — 10M Tier A alone was **not** reached.
- **Tier B (slug-derived title): 4,361,931** — not called high-quality.
- **Tier C (metadata-only official snapshots): 99,828** — not called high-quality.
- Zero synthetic rows counted. Dedup by SHA1 hash of lowercased stripped URL.
  Cross-source duplicates removed at merge: 210,665 duplicate hashes between
  the pre-bulk corpus (6,432,378) and the bulk staging set.
- Relevance: Egypt/Arab/global finance-media + finance-media/Egypt research =
  **5,949,108**; general/general-text/general-research = **4,941,571** (labeled
  as general, not disguised as relevant).
- Date range 2000-01-01 → 2026-12-31 (a small number of publisher `lastmod`
  dates are future-dated, e.g. 72 sitemap rows after 2026-12-13; kept as
  published by the source, flagged here).
- 60,943 distinct source names (inflated by Internet Archive collection/
  contributor names — not 60k news outlets). 198,956 titles mention مصر/Egypt.
  2,248,510 entries dated since 2024-01-01.
- An "entry" = dated, sourced, deduplicated record with title + canonical URL.
  It is **not** full text and **not** verified truth.

## Quality tiers (enforced at ingest)

- **A**: real full title (not slug-derived/truncated), valid date, named
  source, canonical URL, deduplicated; snippet where the source provides one.
- **B**: slug-derived title or missing snippet, but dated/sourced/URL.
- **C**: metadata-only snapshots (Wayback official-domain captures).

## Counts by tier × relevance

| tier | relevance | count |
|---|---|---:|
| A | general_text (Internet Archive texts) | 4,319,043 |
| A | research_finance_media | 961,801 |
| A | egypt_finance_media | 425,300 |
| A | arab_finance_media | 383,125 |
| A | global_finance_media | 243,183 |
| A | research_general | 61,048 |
| A | research_egypt | 26,457 |
| A | general | 8,963 |
| B | arab_finance_media | 2,967,078 |
| B | general | 552,517 |
| B | egypt_finance_media | 469,216 |
| B | global_finance_media | 373,120 |
| C | arab_finance_media | 98,790 |
| C | egypt_finance_media | 1,038 |

## Counts by source type

| source_type | count |
|---|---:|
| ia_texts (Internet Archive scrape metadata) | 4,730,160 |
| sitemap_archive (publisher sitemaps) | 4,538,104 |
| wordpress_api (WP REST, Tier A) | 692,493 |
| crossref_research | 590,509 |
| gdelt_gkg (filtered GKG samples) | 185,641 |
| wayback_official_snapshot | 99,828 |
| europepmc_research | 42,866 |
| google_news_rss | 5,990 |
| s2_research (Semantic Scholar) | 4,814 |
| gdelt_doc | 250 |
| rss_live | 22 |
| commoncrawl_index | 2 |

## Method per source

- **WordPress REST** (`fetch_wp10m.py`): 556 candidate sites probed, 59 working
  endpoints advertising 23,854,398 posts; 692,493 Tier A fetched (40 sources,
  egypt 452,381 / global 240,112), per-host ≥0.55s pacing, stop-host on
  403/429, checkpointed `next_page`. Download recorded 173.5 MB. Resumable to
  several million more Tier A from the same endpoints.
- **Publisher sitemaps** (`fetch_sitemaps10m.py`): 221 outlets defined, 82 hosts
  with entries, 3,076,662 new (Tier A 361,827 via `news:title`, Tier B
  2,714,846 slug). Per-host pacing, stop on 403/429, caps per host.
  Download ≥0.58 GB (lower bound; in-progress hosts at restart uncounted).
  ~35 domains blocked by egress proxy tunnel-403 (recorded, not bypassed);
  numeric-ID archive sites yield ~0 usable titles.
- **Research APIs** (`fetch_research10m.py`): Crossref/Semantic Scholar/
  EuropePMC/IA finance-media queries, 910,071 Tier A staging. The fetching
  subagent was killed by a service restart; the staging DB persisted and was
  merged; per-source download bytes were not recorded.
- **Bulk** (`fetch_bulk10m.py`): Internet Archive texts scrape API
  (mediatype:texts, 2000–2026, eng/ara, title ≥20 chars) + Crossref general
  year slices; ~4.48M Tier A staging, relevance-tagged general_text unless
  finance/media keywords matched. IA second run alone +1,439,661 entries,
  0.53 GB, 25.5 min.
- **GDELT GKG** (`fetch_cc_gdelt.py`): 185,747 Tier B (4 files/day on the 1st
  of each month 2020–2023, finance/Egypt-filtered; ~1.07 GB downloaded).
  Common Crawl CDX yielded only 2 usable rows for Egyptian domains — abandoned.
- **Pre-existing corpus** (1,625,171; see CORPUS_500K.md): sitemap archive
  1,519,081, Wayback official 99,828, Google News RSS 5,990 (stopped at first
  429), GDELT DOC 250, live RSS 22.
- Merge: staging DBs merged into `media360.db` corpus table with tier/relevance
  columns; WP Tier A upgraded 49,680 existing B/C rows. Bulk merge used
  append + hash-index dedup (`merge_bulk_fast.py`) after per-row PK inserts
  proved IO-bound on this VM. FTS5 title index rebuilt over all rows in 222s.

## Retrieval proof (FTS5, final scale)

- «ضريبة القيمة المضافة» → 221 matches, 813 ms (top hit 2026-12-11, Tier A).
- «وزارة المالية» → 1,189 matches, 2,782 ms (includes date-ordered join).
- «ضريبة» → 1,513 matches, 2,681 ms.
- Samples: Tier A 2026-12-13 النهار «اتفاق لتمهيد الطريق أمام التحقق من عدم
  انتشار الأسلحة البيولوجية»; Tier B 2016-11-29 أموال الغد slug title
  (truncated, as labeled); Tier C mof.gov.eg Wayback snapshot metadata.
- Full stats scan: 48.0s (`stats10m.py` → `corpus10m_stats.json`).

## Storage / download / runtime

- `media360.db`: 7,970,820,096 bytes on disk, of which 799,845 of 1,946,001
  pages are freelist (from the table swap; VACUUM deferred) — live data
  ≈4.7 GB including FTS5 index and hash index.
- Staging DBs retained for reproducibility: bulk 1.61 GB, sitemaps10m 1.26 GB,
  wp10m 0.60 GB, research10m 0.44 GB, cc_gdelt 0.12 GB (+ older staging).
- Disk after: 98 GB free of 150 GB.
- Download: measured lower bounds — WP 173.5 MB, sitemaps ≥0.58 GB,
  GDELT ~1.07 GB, IA bulk second run 0.53 GB plus earlier IA/research/
  original-corpus fetches (research bytes unrecorded due to restart).
  Total is a few GB; no exact total is claimed.
- Runtime: fetching ran across 2026-12-13 in parallel checkpointed segments
  with two service restarts killing background processes (staging DBs and
  checkpoints persisted; fetchers resumed). Merge + FTS + stats took hours
  wall-clock under shared-CPU/IO limits (1.5 shared CPUs).
- Spend: $0. No signups, no API keys. Per-source stop on 403/429 throughout.

## Limits and what remains unreachable

- **10M Tier A relevant news is not reachable** from public sources in this
  timeframe without licences/APIs: Egyptian/Arab outlets mostly expose
  slug-only sitemaps (Tier B), numeric-ID URLs (no title), or block bots
  (403/proxy). Tier A at scale came from WordPress REST (692k, headroom
  ~23.2M advertised posts), research metadata (~1.05M relevant), and IA texts
  (4.32M general — real titles, but general relevance, labeled as such).
- Relevance dilution is explicit: 45% of the corpus is general/general-text.
  The directly Egypt/finance/media-relevant core is 5.95M; Egypt-titled
  entries are 198,956.
- Source bias: large sitemap hosts (المال, العين الإخبارية, Express Tribune,
  Al Bawaba, النهار…) and IA dominate counts; distinct-source count is
  inflated by IA names.
- Google News RSS rows (5,990) are evaluation-only, not production sources.
- Gap closers: longer paced WP REST harvesting (resumable, several M Tier A),
  licensed news feeds, platform API access, publisher partnerships.

## Verification after merge

- `benchmark.py`: topic 0.933, sentiment 0.967, flag 1.000, verification
  guard 0.833 (synthetic/adversarial, disclosed) — unchanged.
- Approval queue selftest: approve→undo→reject→undo, state restored to
  pending, audit entries recorded.
- Dashboard corpus section regenerated from `corpus10m_stats.json`;
  PROPOSAL_STAGE1.md corpus figure updated with the tier-honest numbers.
