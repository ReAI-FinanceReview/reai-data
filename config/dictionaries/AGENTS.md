<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-05T00:00:00Z -->

# config/dictionaries

## Purpose
Korean-language reference data for the Bronze → Silver cleansing stage. These files encode
domain knowledge (bank/app brand variants, abusive language, low-signal tokens) that no general NLP
model provides, so cleansing output quality is directly tied to their contents.

## Key Files

| File | Description |
|------|-------------|
| `synonyms.json` | Flat JSON map of surface form → canonical form, mostly banking-app brand variants (`"신한 슈퍼 SOL": "신한슈퍼솔"`). Wired in as `SYNONYMS_PATH` by `src/processing/cleanse.py:27` |
| `profanity.json` | JSON map of term → tag, or term → `{"category": tag, "match": mode}` for a term that needs a word boundary (#92); tags are `[PROFANITY]`, `[CONTEMPT]`, `[STRONG_NEG]`, `[THREAT]`. Wired in as `PROFANITY_PATH` by `src/processing/cleanse.py:28` |
| `stopwords.txt` | 52 low-signal Korean tokens, one per line (the file has no trailing newline, so `wc -l` under-reports by one) (`앱`, `어플`, `하다`, …). Currently not read by any code path |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- `synonyms.json` is a flat `{string: string}` map — no nesting, no arrays; its loader assumes that
  shape. `profanity.json` values are either a tag string or an object with `category` (the tag)
  and `match` (#92):
  - `substring` (the default, and what a plain string value means): replaced anywhere inside an
    eojeol, unless an ASCII letter, digit or `_` touches it. Right for terms that never occur
    inside ordinary words (`ㅅㅂ`, `병신`, which are profanity even with endings attached).
  - `word`: replaced only as a whole eojeol (`쳐`: `쳐 해` is tagged, `고쳐주세요` and
    `고쳐 주세요` are not).
  - `word_end`: replaced only at the end of an eojeol, with anything attached before it (`꺼져`:
    `걍꺼져` is tagged, `꺼져요` and `꺼져서` are not; a casual `앱이 꺼져` still is).
  An unknown `match` fails `ReviewCleaner` at load time. Before adding or relaxing a short term,
  count its occurrences in the real corpus by position (whole eojeol, start, end, inside) and pick
  the mode that keeps the true positives; `git log` on this file links the counts used so far.
- Keep them UTF-8 without a BOM; the review corpus is Korean and encoding damage is silent.
- Profanity tags are replacement tokens: `ReviewCleaner` substitutes the JSON value verbatim into
  `refined_text` (`src/processing/cleanse.py:144-156`), and no code downstream branches on a
  specific tag. The one generic consumer is Gold ABSA's skip check, which strips every bracketed
  upper-case tag (regex `\[[A-Z_]+\]`, e.g. `[PROFANITY]`) before testing for Hangul
  (`_PLACEHOLDER_RE` in `src/gold/absa_analyzer.py`), so keep new tags in that shape: square
  brackets around upper-case letters and underscores only. A new tag string needs no code change,
  but it does change `refined_text` and everything built on it.
- Synonym canonicalization affects ABSA keyword grouping and therefore `fact_service_aspect_daily`
  rows. A mapping change is an analytics change, not just a text change.
- `stopwords.txt` is referenced only in prose (`src/schemas/parquet/review_preprocessed.py:24`
  describes stopword removal). Confirm the actual consumer before assuming it is live.
- The DB also has `synonyms` and `profanities` tables (`sql/schema_v4.sql:389,414`; models in
  `src/models/dictionary.py`). `FinancialTerm` (`financial_terms`) exists only as an ORM model — no
  DDL creates it, so querying it fails. These files are the file-based path used by the cleansing
  CLI; keep the two in mind when changing either.

### Testing Requirements
`tests/test_cleanse.py` writes its own temporary dictionaries, so edits here are not covered
automatically. Verify with a real cleansing run over a known Bronze partition:

```bash
PYTHONPATH=. uv run python scripts/cleanse_reviews.py --date YYYY-MM-DD
```

### Common Patterns
Longest-match-first replacement is expected — order variants so the most specific surface form is
present (`"신한 슈퍼 SOL"` alongside `"슈퍼솔"`).

## Dependencies

### Internal
`scripts/cleanse_reviews.py`, `src/processing/cleanse.py`, `src/models/dictionary.py`.

### External
None (data files only).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
