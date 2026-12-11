<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-11T00:00:00Z -->

# src/gold

## Purpose
Gold layer: turns cleansed Silver review text into analytics. Three analyzers run per review in a
fixed order (embedding → ABSA → action analysis) under `GoldOrchestrator`, which owns the
`CLEANED → ANALYZED | SKIPPED | FAILED` state transition. Department assignment then routes `ANALYZED`
reviews to an owning organization as a separate step, and `GoldAggregator` rolls `ANALYZED`
reviews into three fact tables plus one denormalized serving mart consumed by the dashboard
backend.

## Key Files

| File | Description |
|------|-------------|
| `orchestrator.py` | `GoldOrchestrator.run(batch_size, limit, target_date)` → `{total, analyzed, skipped, failed}`. Selects `CLEANED` rows plus `FAILED` rows with `retry_count < 3`, runs the three analyzers, commits per chunk, and records `error_message` (truncated to 2000 chars) on failure. An `AnalysisSkipped` from ABSA becomes the terminal `SKIPPED` with `error_message = skip:<reason>` and no retry increment |
| `skip.py` | `AnalysisSkipped(reason)` and the reason codes `empty` / `non_korean` / `no_aspect` (issue #94). Dependency-free so the orchestrator can catch it without importing analyzer modules eagerly. The cleanse step imports it too, to mark a review with empty Bronze text `skip:empty` (`SKIP_EMPTY_MESSAGE` in `src/processing/cleanse.py`), so keep it free of heavy imports |
| `embedding_generator.py` | `GoldEmbeddingGenerator`: vectorizes `reviews_preprocessed.refined_text` into `review_embeddings` (default model `text-embedding-3-small`) |
| `absa_analyzer.py` | `GoldABSAAnalyzer`: keyword/sentiment/category extraction into `review_aspects`. `S_final = 0.5 + (S_base − 0.5) × W_adv` (an adverb scales the distance from neutral, so `너무 느려요` is more negative than `느려요` and a neutral keyword stays 0.5), negation flips to `1.0 - S_final`, range 0.0–1.0. Category resolution is rule-based first, then embedding cosine similarity ≥ 0.8, else unclassified. Extraction runs Okt nouns and appends the predicate step's keywords (Okt stems, `안`/`못` + function verb, `잘 쓰고 있` phrase), skipping keywords the nouns already gave. Only when nouns yield nothing does it fall back to the surface dictionary (leftmost-longest match), then to the predicate step alone. `process()` raises `AnalysisSkipped` for empty, Hangul-free, or aspect-less text |
| `action_analyzer.py` | `GoldActionAnalyzer`: `is_attention_required` rules (rating ≥ 4 with sentiment < 0.4, or rating ≤ 2 with sentiment > 0.6) and `is_action_required` via Snorkel-style labeling functions + a majority vote written in plain Python (the `snorkel` package is not a dependency), plus a one-sentence LLM summary into `review_action_analysis`: `responses.create` with the `summary` role (`SUMMARY_INSTRUCTIONS` as instructions, the review as input). Each call writes one `review_llm_analysis_logs` row whose `result_payload` is the cost ledger `{summary, role, usage{input_tokens, output_tokens, reasoning_tokens, cached_tokens}, cost_usd, model_returned}`; an answer without output text is `FAILED` with `error_message = empty_output` (usage kept, it was billed) and leaves `review_summary` NULL, as does a disabled or failing call (its `error_message` is the last error's class and message, e.g. the API's reason for a rejected parameter), while the review still becomes `ANALYZED` |
| `dept_assigner.py` | Department assignment (issue #40): `expand_org_path()` plus two interchangeable `Assigner` implementations — keyword-intersection rules and an LLM assigner (Structured Outputs through `responses.parse`, the `dept_assign` role, no sampling field) — both emitting the shared `Assignment` type. The LLM log's `result_payload` is `{choice, role, usage (plus total_tokens and attempts), cost_usd, model_returned}`; its `params` are the request params without `model` plus `retrieval_top_k` (the candidate retriever's, not a sampling field) and `candidates` |
| `llm_roles.py` | The LLM role config (S0): `load_role(role)` reads `llm.roles.<role>` from `config/crawler_config.yml` (`provider` must be `openai`, `reasoning_effort`, `max_output_tokens`), applies the env override (`MODEL_ENV`: `DEPT_ASSIGN_MODEL` for `dept_assign`), refuses a resolved model that `banned_prefix(model, llm.banned_model_prefixes)` matches (the id is lower-cased, cut to what follows its last `/` and stripped of a leading `ft:` first), and resolves and validates the model's `llm.prices` entry once into `LLMRole.price` (exactly `input`, `cached_input`, `output`, each a non-negative number; `None` for a model without a price). Every failure is a `ValueError` naming the role, a missing or unreadable file, section or key included, so the two callers disable the LLM call instead of failing their step; `resolve_model(role)` is its model. `request_params(role)` is the only source of the model arguments sent (`model`, `reasoning.effort`, `max_output_tokens`, `store: false` because the Responses API stores responses by default and the old Chat Completions call did not; never `temperature` / `top_p` / `top_k`); `extract_usage(response)` and `LLMRole.cost_usd(usage)` (prices per 1M tokens; cached input at its own price, reasoning tokens already inside `output_tokens`; `None` without a price) build the log ledger without re-reading the YAML after a billed call. `cost_usd(model, usage)` is the same validation and arithmetic for callers without a role |
| `assigner_ids.py` | The `ASSIGNER_RULE` / `ASSIGNER_LLM` discriminator constants and `KNOWN_ASSIGNERS`. `reviews_assigned` is unique on `(review_id, assigner)` so rule and LLM results coexist for comparison |
| `dept_eval.py` | Label-based evaluation harness: `load_labels()`, `match_kind()`, `evaluate()`, `format_report()`. Scores stored assignments against a human-labeled CSV |
| `aggregator.py` | `GoldAggregator.run(target_date, retention_days=14)`, `run_range(start_date, end_date)`, `run_all()`. UPSERTs `fact_service_review_daily`, `fact_service_aspect_daily`, `fact_category_radar_scores`, `srv_daily_review_list` |
| `__init__.py` | Package marker only — no re-exports, so import modules directly |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- Analyzer order in `_process_one` is a real dependency chain: ABSA's embedding-similarity category
  fallback needs the embedding row to already exist. Do not reorder or parallelize it.
- Each analyzer exposes both `process(session, review_id) -> bool` (orchestrated, shares the caller's
  session/transaction) and `process_batch(batch_size, limit)` (standalone). Add new analyzers with
  both entry points.
- Returning `False` from `process()` is treated as failure — the orchestrator raises, marks the row
  `FAILED`, and increments `retry_count`. Never swallow an analyzer error into a `True` return.
- Raise `AnalysisSkipped` only when a retry would give the same answer (the input itself cannot be
  analyzed). A missing or failing dependency is not such a case: ABSA returns `False` on zero
  aspects when Okt is unavailable or `Okt.nouns` raised, skips the predicate step in both cases
  (a healthy run might have found nouns), and the predicate step lets Okt errors propagate. The one
  exception: when the predicate step is appended after noun keywords and cannot align Okt tokens to
  the text (`_SpanMisalignment`), the noun keywords are kept, since a retry cannot align them either.
- `_MAX_RETRY = 3` in `orchestrator.py:28` is the retry ceiling; rows past it are the review-level
  dead letters queried by `src/pipeline/failures.py`.
- Aggregation must stay idempotent (UPSERT) — Airflow retries and manual backfills re-run the same
  date. `srv_daily_review_list` is range-partitioned by `date`: `GoldAggregator` creates the
  partition for the date it writes (`aggregator.py:298-317`) and, after each run, drops partitions
  older than `retention_days` (default 14, `aggregator.py:272-296`), so a backfill of an older date
  is dropped again by the same run.
- Scheduled runs aggregate a single date; `run_range` exists only for manual repair
  (`docs/superpowers/specs/2026-04-18-aggregate-range-backfill-design.md`).
- ABSA yielding zero aspects must not orphan or drop mart rows — that regression is covered by the
  `absa-orphan-integrity` fixes; keep the tests that pin it. Zero aspects ends in `SKIPPED`, never
  `ANALYZED`.
- New ABSA vocabulary must be justified on reviews outside the cases it is meant to fix: check
  that its polarity matches star ratings on existing `ANALYZED` reviews (the #94 and #117 case
  analyses are in the descriptions of PR #118 and PR #136). Removing a word works the same
  way: `업데이트`, `개선`, `해결` left `_SENTIMENT_DICT` because most reviews using them were
  1–2★ complaints and requests. A sentiment noun that banking apps use as a feature-name prefix
  (`간편인증`) goes into `_FEATURE_NAME_PREFIXES`, which scores it neutral unless the syllable right
  after it is one of the `하다` ending syllables listed next to that constant (`간편한`,
  `간편합니다`). The check reads that one syllable only, so a feature name whose next word starts
  with such a syllable (`간편할부`, `간편해외송금`) still scores as sentiment; no local review has
  one yet. Predicate-step vocabulary never goes into `_SENTIMENT_DICT` / `_CATEGORY_KEYWORDS`: the
  surface dictionary would then claim it first in a review without nouns, as a substring under the
  ±3-token window, and skip the predicate step's adjacent negation and phrase keywords (a test pins
  `너무 귀찮고 불편해요` to `불편` alone), and a short stem there also matches inside unrelated words
  (`쉽` inside `아쉽네요`). A predicate-only stem matches only as an Okt Verb/Adjective stem (a test
  pins this). Where it goes instead: a sentiment stem into
  `_PREDICATE_LEXICON`; a function verb that `안` turns into an outage report into
  `_NEGATED_FUNCTION_VERBS`, which generates its `안X` phrase keyword; an Okt stem mis-analysis
  into `_STEM_ALIASES`. Any other phrase keyword needs an entry in `_PHRASE_KEYWORDS` and code in
  the predicate step that emits it.
- Negation differs by step, decided per keyword. Noun and surface-dictionary keywords use the
  ±3-token window (`_has_negation`). A predicate-step keyword, including one appended after the
  nouns, is negated when the token right before it is `안`/`못`, or when `_long_form_denies`
  holds: the predicate's surface ends in a `-지` form (`_LONG_FORM_ENDINGS`, including particles Okt
  attaches such as `귀찮지가`, `귀찮질`) and the next token is the long-form `않다` or `못`+`하다`
  (`귀찮지 않아요`; not `느려서 못 하겠어요`). Short and long forms together cancel out. A wish,
  request, obligation, question, or conjecture (`않게 해주세요`, `않았으면`, `않나요`, `않길`,
  `않아야`, `않습니까`, `않는지`, `않을텐데`, `않을 텐데`, `않아요?`, `않게 됐어요?`) is not a denial;
  `않으면서`, a reason (`않길래`, `않는지라`), an inference (`않나 봐요`, `않은가 봐요`), and a
  realized result (`않게 됐어요`, but not `않게 됐으면`) are. Unifying the two rules was measured
  in #117 and deferred: on the local data the window changes a single sentiment keyword's score
  (`먹통` in `먹통입니다 저장 버튼이 안 눌려`, wrongly), while adjacency cannot read `오류가 안 나요`
  at all. Phrase keywords in `_PHRASE_KEYWORDS` carry their own polarity and are never flipped.
- Embedding and LLM summary calls require a live `OPENAI_API_KEY`.
- LLM models are chosen in `llm.roles` (`config/crawler_config.yml`), never in code: a string
  constant in `src/`, `scripts/` or `dags/` that `banned_prefix` matches fails
  `tests/unit/test_no_banned_model_literals.py`,
  and a banned resolved model (config or `DEPT_ASSIGN_MODEL`) is refused at start-up. The refusal
  disables the call rather than raising: the summary is skipped (NULL, which the post-aggregate
  `summary_null_rate` warning surfaces) and every LLM assignment is recorded as failed, which
  `run_dept_assign` tolerates with a warning while `llm` is not the production assigner. Send
  request arguments only through `request_params`; no sampling field on any provider (#17′).
- Department assignment is **not** inside `GoldOrchestrator`. It is its own pipeline step
  (`run_dept_assign` / `scripts/assign_dept.py`) that reads `ANALYZED` rows and must leave
  `processing_status` at `ANALYZED`. The mart queries in `aggregator.py` select `ANALYZED`, so
  advancing the status would drop assigned reviews out of the marts, and the enum has no
  `ASSIGNED` member to advance to.

### Testing Requirements
```bash
PYTHONPATH=. uv run pytest \
  tests/unit/test_gold_orchestrator.py tests/integration/test_gold_orchestrator_integration.py \
  tests/unit/test_gold_absa_analyzer.py tests/integration/test_gold_absa_analyzer_integration.py \
  tests/unit/test_gold_action_analyzer.py tests/integration/test_gold_action_analyzer_integration.py \
  tests/unit/test_gold_llm_roles.py tests/unit/test_no_banned_model_literals.py \
  tests/unit/test_gold_embedding_generator.py \
  tests/integration/test_gold_embedding_generator_integration.py tests/unit/test_gold_aggregator.py \
  tests/unit/test_gold_dept_assigner.py tests/integration/test_gold_dept_assigner_integration.py \
  tests/unit/test_backend_datamart_contract.py \
  tests/integration/test_backend_datamart_contract_integration.py -q
```
Database-backed tests need the Docker test database; start and connect it as described in
`tests/AGENTS.md` (Testing Requirements).
Mart output must also satisfy `docs/backend-datamart-contract.md`.

### Common Patterns
- Analyzer modules are imported lazily inside `GoldOrchestrator.__init__`, so importing the
  orchestrator does not load them. `openai` and `konlpy` are required dependencies that the analyzer
  modules import behind `try/except ImportError`; without `konlpy`, ABSA falls back to dictionary
  matching with a warning (`absa_analyzer.py` `_init_okt`).
- The orchestrator commits once per `batch_size` chunk and rolls back the whole batch on an
  unexpected exception.

## Dependencies

### Internal
`src/models/` (`review_master_index`, `review_aspects`, `review_embedding`,
`review_action_analysis`, `fact_*`, `srv_daily_review_list`), `src/utils/db_connector.py`,
`src/utils/logger.py`, `src/processing/cleanse.py` output.

### External
`openai`, `konlpy`, `pgvector`, `sqlalchemy`.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
