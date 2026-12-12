<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# config/dictionaries

## Purpose
Korean-language reference data for the Bronze → Silver cleansing stage. These files encode
domain knowledge (bank/app brand variants, abusive language, low-signal tokens) that no general NLP
model provides, so cleansing output quality is directly tied to their contents.

## Key Files

| File | Description |
|------|-------------|
| `synonyms.json` | Flat JSON map of surface form → canonical form, mostly banking-app brand variants (`"신한 슈퍼 SOL": "신한슈퍼솔"`). Wired in as `SYNONYMS_PATH` in `src/processing/cleanse.py`; also the default of `normalize_keyword` (`src/processing/morph.py`), which maps a Silver keyword only on an exact match |
| `profanity.json` | JSON map of term → tag, or term → `{"category": tag, "match": mode}` for a term that needs a word boundary (#92); tags are `[PROFANITY]`, `[CONTEMPT]`, `[STRONG_NEG]`, `[THREAT]`. Wired in as `PROFANITY_PATH` in `src/processing/cleanse.py`; also the default of `build_display_text`, which masks the Silver `display_text` with the same loader |
| `stopwords.txt` | 52 low-signal Korean tokens, one per line (the file has no trailing newline, so `wc -l` under-reports by one) (`앱`, `어플`, `하다`, …). Currently not read by any code path |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- `synonyms.json` is a flat `{string: string}` map — no nesting, no arrays; its loader assumes that
  shape. `profanity.json` values are either a tag string or an object with exactly `category` (the
  tag) and `match` (#92). Matching ignores case, as flashtext did. An eojeol here is a run of word
  characters in the text the earlier cleansing steps produce, so a symbol those steps keep (such
  as `..`) also ends one.
  - `substring` (what a plain string value means): replaced anywhere inside an eojeol, unless an
    ASCII letter, digit or `_` touches it. Right for terms that never occur inside ordinary words
    (`ㅅㅂ`, `병신`, which are profanity even with endings attached).
  - `word`: replaced only as a whole eojeol (`쳐`: `쳐 해` is tagged, `고쳐주세요`, `고쳐 주세요`
    and `쳐다보지도` are not). Known false positive: typing-sense `쳐` written as its own eojeol
    (`비번 다시 쳐 봐도`) is tagged too.
  - `word_end`: replaced only at the end of an eojeol, with anything attached before it (`꺼져`:
    `걍꺼져` is tagged, `꺼져요` and `꺼져서` are not; a casual `앱이 꺼져` still is, and so is
    `꺼져…진짜`, because normalization turns `…` into `..`).
  `ReviewCleaner` fails at load time on an empty term, an object without exactly those two keys,
  an unknown `match`, or a tag not shaped like the ones below. Before adding or relaxing a short
  term, count its occurrences in the real corpus by position (whole eojeol, start, end, inside),
  pick the mode that keeps the true positives, and add the cases to the shipped-dictionary test in
  `tests/unit/test_cleanse.py`. The counts behind the current modes are in PR #97 (`쳐`, `미친`) and
  PR #161 (`꺼져`, `꺼져라`, `쳐`); `git log -- config/dictionaries/profanity.json` lists both.
- All profanity terms are joined into one regular expression tried at every position, so cleansing
  cost grows with the number of terms. That is negligible at tens of terms; measure before loading a
  list of thousands.
- Keep them UTF-8 without a BOM; the review corpus is Korean and encoding damage is silent.
- Profanity tags are replacement tokens: `ReviewCleaner` substitutes the tag (the string value, or
  the object's `category`) verbatim into `refined_text` (`_load_profanity_rules` and
  `_apply_profanity_rules` in `src/processing/cleanse.py`), and
  no code downstream branches on a specific tag. The one generic consumer is Gold ABSA's skip check,
  which strips every bracketed upper-case tag (regex `\[[A-Z_]+\]`, e.g. `[PROFANITY]`) before
  testing for Hangul (`_PLACEHOLDER_RE` in `src/gold/absa_analyzer.py`), so keep new tags in that
  shape: square brackets around upper-case letters and underscores only. A new tag string needs no
  code change, but it does change `refined_text` and everything built on it.
- Both files also feed the Silver texts (S1): `profanity.json` the `display_text` of every review
  (never `model_input_text`, the LLM input, which keeps profanity), `synonyms.json` the Gold v2
  keyword normalisation (never a body text). Their output is versioned by `SILVER_VERSION` in
  `src/processing/cleanse.py`, so an edit to either file bumps it in the same change, and
  `scripts/backfill_silver_text.py --apply` then rebuilds the stored Silver texts.
- Synonym canonicalization affects ABSA keyword grouping and therefore `fact_service_aspect_daily`
  rows. A mapping change is an analytics change, not just a text change. The same holds for
  profanity changes. Stored `refined_text` changes only when reviews are re-cleansed. Reviews
  already `ANALYZED` keep Gold results built from the old text until those reviews go through Gold
  again.
- `stopwords.txt` is referenced only in prose (`src/schemas/parquet/review_preprocessed.py:24`
  describes stopword removal). Confirm the actual consumer before assuming it is live.
- The DB also has `synonyms` and `profanities` tables (`sql/schema_v4.sql:392,417`; models in
  `src/models/dictionary.py`). `FinancialTerm` (`financial_terms`) exists only as an ORM model — no
  DDL creates it, so querying it fails. These files are the file-based path used by the cleansing
  CLI; keep the two in mind when changing either. The `profanities` table has no tag or match-mode
  column, so it cannot hold what `profanity.json` now says.

### Testing Requirements
Most of `tests/unit/test_cleanse.py` writes its own temporary dictionaries. One test loads the shipped
`profanity.json` and pins the #92 cases (`꺼져`, `꺼져라`, `쳐`); other edits are not covered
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
