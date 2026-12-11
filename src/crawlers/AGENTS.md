<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-11T00:00:00Z -->

# src/crawlers

## Purpose
Bronze-layer ingestion. Each crawler pulls reviews for its store's app-id list, converts the raw API
payload into `AppReviewSchema` records, writes them as Parquet to OCI Object Storage, and registers an
`ingestion_batch` row in `PENDING`. Crawlers never write `review_master_index` — that is the load
stage's job (`src/loaders/`), which keeps crawl failures isolated from DB state.
Each store crawler's `run()` returns a `StoreCrawlSummary` (issue #127): an outcome per app
(`ok` / `feed_empty` / `gap` / `error`, warnings when not `ok`) and a store-level `failure` that
makes that store's crawl step fail.
`app_version_backfill.py` is a one-off maintenance module, not a crawler: it re-fetches reviews
already in `app_reviews` and UPDATEs only their NULL `app_version`, plus `updated_at` (issue #125).
`play_contract_check.py` is not a crawler either: an opt-in check that asks the live Play store for
one page per configured app and reports whether the answer still has the shape
`playstore_reviews.py` reads (issue #137). Nothing runs it on a schedule.

## Key Files

| File | Description |
|------|-------------|
| `base_crawler.py` | `BaseCrawler(ABC)`: config/app-id loading, request pacing, `collect_app_records()`, `save_crawl_batch()`, `save_daily_batch()`, `run()` template. Owns Parquet format consistency for all stores |
| `appstore_crawler.py` | `AppStoreCrawler`: reads each app through `appstore_rss.read_feed` with `EmptyPageRetry` from `appstore.empty_page_retries` / `appstore.empty_page_retry_backoff_seconds`, and the run-wide wait budget `appstore.empty_page_retry_budget_seconds` (issue #130). `read_reviews` never stops at an empty page. An app with stored reviews is read until a page shows a review at or before its newest stored `review_master_index.review_created_at` (`_newest_stored_review_times`, one query per run; crawlers only read that table), up to `appstore.pages_to_crawl`; only reviews newer than it are kept, and of a read with a hole only the pages below the hole (`_joined_from`; the rest are `deferred`). An app without stored reviews stops once `appstore.max_reviews_per_app` reviews are in. App-id file from `config.app_ids.appstore`. `run()` returns a `StoreCrawlSummary` with each app's `read_outcome` and RSS counts, and sets `failure` at the empty-feed cutoff (`appstore.max_consecutive_empty_feeds`) or when every requested app read nothing. App name: the RSS app-metadata entry's `im:name`, else `app_{app_id}`. Record `app_version` comes from the entry's `im:version.label` via the static `_extract_app_version` |
| `playstore_crawler.py` | `PlayStoreCrawler`: reads each app through `playstore_reviews.fetch_reviews_page` (`get_playstore_reviews`: up to `playstore.reviews_per_app` newest reviews, at most `playstore.page_size` per request, following continuation tokens until a page has none; `run()` reads through `_read_reviews`, which also returns the `PlayReviewsError` that stopped it, and `get_playstore_reviews` raises it); app-id file from `config.app_ids.playstore`. `run()` returns a `StoreCrawlSummary` (`ok` / `feed_empty` / `error` per app; an app whose request failed is `error`, keeping as records and in `fetched` the reviews read before the failure) whose `failure` is `playstore_failure`: every app returned zero reviews. App name: the catalog `apps` row's name when that row exists, else `app_{app_id}`. Record `app_version` comes from `reviewCreatedVersion` via the static `_extract_app_version`, `None` when the store omits it |
| `playstore_reviews.py` | The one Play reviews client, shared by `PlayStoreCrawler`, the backfill and the contract check (issue #133), replacing google-play-scraper: `fetch_reviews_page` (one batchexecute POST per page to the `playstore.reviews_url` template with RPC id `playstore.reviews_rpc_id`, through `requests` with TLS verification and `global.timeout`; raises `PlayReviewsError` on failure, as its subclass `PlayRequestError` when no answer could be read: retries run out, a TLS failure, any other `requests` error; a URL `requests` cannot use stays `PlayReviewsError`; transport errors are named by `_exception_classes` only), `parse_reviews_response` (also raises `PlayReviewsError` for a review without a non-empty string `reviewId`, an int `score` from 1 to 5 and an int epoch `at`, which every live review carried), `review_from_item` (google-play-scraper 1.2.7's payload positions for `reviewId`, `userName`, `score`, `content`, `at`, `thumbsUpCount`, `replyContent`, `repliedAt`, `reviewCreatedVersion`), `PlayPage` (`reviews`, `next_token`) and `play_reviews_settings` / `PlayReviewsSettings` |
| `play_contract_check.py` | Opt-in live check of the Play answer (issue #137). `check_contract` requests the first page (newest first) of each `playstore.contract_check.apps` app once through `fetch_reviews_page`, waiting `global.delay_between_requests` between apps, and `check_app` / `check_reviews` give each app `ok`, `drift` or `inconclusive`. `PlayRequestError` is `inconclusive`. `drift` is any other `PlayReviewsError`, an empty first page, a full first page (`page_size` reviews) without a next-page token, a review whose `at` the client could not convert (for example a switch to milliseconds), a page that is not newest first (compared as instants, so the repeated hour of a DST change is no drift), an optional value of the wrong type (`OPTIONAL_FIELD_TYPES`), a field filled less often than `min_filled_ratio`, a reply without its time or the reverse, and a `reply_apps` app replying less often than `min_reply_ratio` among reviews older than `reply_min_age_days`; with no review that old the reply ratio goes to the app's `skipped` list instead. `ContractReport.status` lets `drift` win over `inconclusive`. A client error is reported as its type and message, which never quote the answer. Settings come from `contract_check_settings` / `load_settings` with no coded defaults, and a value the check cannot use raises `ValueError` before any request. Entry point: `scripts/check_play_contract.py`; runbook below |
| `unified_crawler.py` | `UnifiedCrawler(config_path, stores)`: runs the chosen stores in order (`CRAWL_STORE_CHOICES`: `appstore`, `playstore`, `all` = App Store then Play) and returns one `StoreCrawlSummary` each. A store's crawler is built and run inside its own `try`, so its exception becomes that store's `failure` and the next store still runs. Deliberately **not** a `BaseCrawler` subclass |
| `appstore_rss.py` | The one App Store RSS reader, shared by `AppStoreCrawler` and the backfill (issue #127): `read_feed` (URL from the `reviews_rss_url` template; reads up to `pages` without stopping at an empty page; `page_size` marks a full page; `on_page` may stop it; a failed request ends it with `error` naming the page), `appstore_review_entries` (keeps entries with `im:rating`, dropping the app-metadata entry), `appstore_app_name`, `appstore_feed_complete`, `FeedRead` (`fetched`, `empty_pages`, `feed_empty`, and the counts `requests` / `empty_responses` (empty answers where reviews were due) / `recovered_pages` / `retry_wait_seconds`), `reviews_due` (page 1, or a page after a full one), `EmptyPageRetry` (asks such a page again, waiting n × backoff before the n-th retry, within `max_wait_seconds`; issue #130), `FeedShapeError` (200 JSON that is not a feed ends the read as a failed request, naming types only) and `read_outcome` (`error` / `feed_empty` / `gap` / `ok`) |
| `crawl_outcome.py` | Crawl outcome types: the `OUTCOME_*` constants, `AppCrawlResult` (per app: `outcome`, `fetched`, `new`, `detail`, and for App Store the RSS counts `requests` / `empty_responses` / `recovered_pages` / `retry_wait_seconds` and the `deferred` reviews held for the next crawl, issue #130), `StoreCrawlSummary` (per store: `apps`, `storage_path`, `failure`, `warnings`, `as_dict`, which also sums those counts) and `playstore_failure` |
| `app_version_backfill.py` | `backfill_app_versions()`: groups `app_reviews` rows with `app_version IS NULL` by app (`load_targets`, App Store first), re-fetches each app (`fetch_appstore_versions`, which reads through `appstore_rss.read_feed`, / `fetch_playstore_versions`, which reads through `playstore_reviews.fetch_reviews_page`), and writes or, in dry-run, counts the matches (`settle_app`, `UPDATE ... SET app_version, updated_at = NOW() ... AND app_version IS NULL`). Misses are split into `unmatched_confirmed` (the store's answer was read in full: `appstore_feed_complete`, or a Play stop in `PLAY_COMPLETE_STOPS`) and `unverified`. Play paging decisions live in `scan_play_page` / `play_stop_reason`. Settings come from `crawler_config.yml` (`load_settings`); `format_report` renders the per-app and per-platform report. Entry point: `scripts/backfill_app_version.py` |
| `exceptions.py` | `ParquetWriteError` — Parquet write failure during the crawl stage |
| `__init__.py` | `Store` enum (`appstore` / `playstore` / `unified`) and the `get_crawler(store, config_path)` factory |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- New stores subclass `BaseCrawler` and implement `crawl_reviews(app_id)`; register them in the
  `Store` enum and `get_crawler()`. Parquet schema consistency comes from the base class — do not
  write Parquet directly from a store crawler.
- `UnifiedCrawler` is an orchestrator, not a crawler. Keep it out of the `BaseCrawler` hierarchy.
- Parquet upload plus `ingestion_batch` registration can be disabled with `ENABLE_PARQUET_WRITE=false`
  (see `.env.example`); code paths must tolerate that flag.
- Request pacing comes from `crawler_config.yml`: `global.delay_between_requests` between
  requests and `global.timeout` per request, the one timeout App Store RSS and Play requests
  share. There are two HTTP request retry settings: `playstore.max_retries` /
  `retry_backoff_seconds` ask a failed Play request again, and `appstore.empty_page_retries` /
  `empty_page_retry_backoff_seconds` / `empty_page_retry_budget_seconds` ask an App Store RSS page
  again when it answered empty where reviews were due (routine crawl only, issue #130). A failed App
  Store RSS request is not retried.
  `global.max_retries` is not a request retry: it is the `ingestion_batch` retry budget that the
  loader uses (`base_crawler.py:42,358,463`). Never hardcode sleeps or retry counts.
- A `ParquetWriteError` must fail the crawl for that batch rather than silently continuing — a
  registered batch with no Parquet object would strand the loader.
- Store field paths live once, in each store crawler's static `_extract_platform_review_id` /
  `_extract_app_version`, and the RSS URL template once, in `appstore.reviews_rss_url`. The
  record builders and `app_version_backfill.match_versions` both call the extractors, and both
  App Store fetchers read the RSS through `appstore_rss.read_feed`, which formats that template;
  change a field or the page handling there, not in a copy. The
  backfill calls them on the classes without an instance, because constructing a store crawler
  creates the `output.base_directory` folders (`BaseCrawler.__init__`) and a `DatabaseConnector`.
  Likewise all three Play readers (the crawler, the backfill and the contract check) go through
  `playstore_reviews.fetch_reviews_page`, and the positions
  inside Play's review arrays live once, in `playstore_reviews.review_from_item`.
- The App Store RSS can answer 200 with no entries for pages inside the range (on 2026-11-26 one
  app returned pages 1-2 and 5-10 empty and 3-4 full; a full local dry-run that day got 325
  empty pages out of 340; from 05:23 UTC every page of every app came back empty).
  `appstore_rss.read_feed` therefore never ends a read at an empty page: it counts it in
  `page_counts` and keeps reading up to `appstore.pages_to_crawl` (or until `on_page` stops it).
  With an `EmptyPageRetry` (the crawl passes one, the backfill does not) it first asks again for an
  empty page where reviews were due, page 1 or a page after a full one, because the empty answers
  come at random per request (issue #130). An empty page after a partial one is the feed's end and
  is asked once.
  An all-empty read is `feed_empty`. `appstore_feed_complete` accepts a read only when the pages
  are full up to the last non-empty one and, if empty pages follow, that one is partial
  (`appstore.rss_page_size`), which is how the feed ends for small apps.
  - Backfill: `fetch_appstore_versions` confirms misses only for a complete read. After
    `appstore.max_consecutive_empty_feeds` `feed_empty` apps in a row the remaining App Store apps
    are skipped (`skipped_after_empty_feeds`); a failed request does not count, because it already
    makes the run exit 1.
  - Crawl: `AppStoreCrawler.run` records `read_outcome` per app (`gap` when reviews came after an
    empty or partial page). It counts apps that read no review at all, an empty feed or a request
    that failed before the first review, and after `appstore.max_consecutive_empty_feeds` of them
    in a row stops requesting (`skipped_after_empty_feeds`), still uploads what it read, and sets
    `StoreCrawlSummary.failure`. An empty feed from an app without stored reviews neither counts
    nor resets the run (it may have no reviews at all), so where such apps sit in the list does not
    change the verdict; when no app of the run has stored reviews (a first crawl) every empty feed
    counts. As a backstop the store also fails when every app it requested read no review at all,
    however few of them have stored reviews (issue #130, PR #170 review).
  - Crawl retry budget: the waits before empty-page retries add up to at most
    `appstore.empty_page_retry_budget_seconds` per run (each app gets what is left); after that an
    empty page is asked once. A run is then bounded by its requests plus that budget.
  - Crawl catch-up (issue #130): an app with stored reviews is read back to its newest stored
    `review_master_index` time, so a day the crawl failed, was cut off or skipped is filled by the
    next crawl, up to `appstore.pages_to_crawl` pages (500 reviews). The newest stored time cannot
    remember a hole, so a read with one (an empty or partial page before the last page with reviews,
    empty pages after a full last page with reviews, or a failed request; empty pages after a partial
    page are the feed's end, as in `appstore_feed_complete`) passes on only the pages below its last
    hole, which join the stored reviews;
    the reviews above it are counted as `deferred` and read again by the next crawl
    (`AppStoreCrawler._joined_from`). Not filled: reviews more than 500 back (the app's `detail`
    flags a read whose pages are all newer than the stored review, and the crawler logs it), and a
    review posted in the same second as the newest stored one.
- A store fails as a whole only when its crawler raises (no app ids, `ParquetWriteError`, the
  database at `create_tables`) or reports `failure` (the App Store cutoff, every Play app empty).
  One app that is empty, has a gap, or fails is a warning: logged at WARNING by the crawler and
  listed in `RunResult.validations[store]['warnings']` by `run_crawl`. A single app such as Hana EZ
  (1472964746), whose page 1 came back empty on the only recorded crawl, must stay a warning.
- Play reviews are read only through `playstore_reviews.fetch_reviews_page`: one request per page,
  TLS verified by `requests` (the process-wide default TLS context is left alone), and
  `global.timeout` per request. Connection errors (a connection dropped while the body is read
  included), timeouts, HTTP 429 / 5xx and a body without a payload that carries PlayGatewayError are
  retried `playstore.max_retries` times, waiting `playstore.retry_backoff_seconds` times the retry
  number. A request that still fails, a TLS failure (certificate verification or handshake, raised
  at once), any other HTTP error, a body that does not parse (the payload-less entry Play sends for
  a bad continuation token included), and a review without a non-empty string `reviewId`, an int
  `score` from 1 to 5 or an int epoch `at` (every live review had all three, so their positions
  moved; the error names the item, the field and its type, never the value) raise
  `PlayReviewsError`, so a failure never looks like the end of the feed or a page of empty reviews.
  No message quotes the response, because once positions move any part of it can be review text or
  a user name: a body without the `)]}'` prefix is described by its length, an entry without a
  payload by its element count and the type of its payload slot, and a json error by its position.
  A transport error is named by its exception classes only (`_exception_classes`, for example
  `ConnectionError(ProtocolError(BadStatusLine))`), because a requests or urllib3 repr can carry
  received bytes such as a status line, a chunk-size line or a redirect target.
  When no answer was read at all (the retried failures once retries run out, a TLS failure, any
  other `requests` error) it is the subclass `PlayRequestError`; the crawler and the backfill catch
  the base class and treat both alike, and only the contract check tells them apart. A URL
  `requests` cannot use (`InvalidSchema`, `MissingSchema`, `InvalidURL`, from the configured
  `playstore.reviews_url` or a redirect) is plain `PlayReviewsError`, raised at once: running again
  gives the same answer.
  No live PlayGatewayError answer has been captured, so its name is matched anywhere in a body, but
  a body with a payload is read as a page: review text can quote the name. The end is a page whose
  payload `[-2]` is null, so it has no next-page token. Play answers an app with no reviews, and an
  app id it does not know, with an empty page and no token. Measured on 2026-11-28 (ko/kr, newest
  first): the 5 apps paged to their end each ended on a partial page without a token, and none of
  about 50 pages from 7 apps was empty or partial with a token.
  - Crawl: `PlayStoreCrawler.run` makes an app whose request failed `error`, a warning. Reviews
    read before a later page failed are kept: they become records and count in `fetched`, as
    `OUTCOME_ERROR` defines and as the App Store crawler and the backfill do. A page without
    reviews that still carries a token also ends the app as `error` (never seen live; following
    it would request pages without end).
  - Backfill: `fetch_playstore_versions` turns `PlayReviewsError` into an `error` stop naming the
    page. The matches found before it are written, the rest stay unverified, and the script exits
    1. An empty page still never ends a read as complete: the first is `feed_empty`, a later one
    `empty_page`, both unverified.
- A Play page with reviews and no next-page token is still not trusted as the end on its own.
  `fetch_playstore_versions` requests that page once more with the same continuation token
  (after `global.delay_between_requests`); `confirm_play_end` merges any targets the second
  answer holds, and `play_end_stop_reason` confirms the end (`exhausted`, misses
  `unmatched_confirmed`) only if both answers carry the same review ids and no token. Anything
  else is `end_not_confirmed` (misses unverified). The check was added for google-play-scraper
  1.2.7, whose `reviews()` swallowed a failed follow-up request and returned the partial list
  without a token. With one request per page and raised errors that cause is gone. It stays
  because the sample above cannot rule out the store itself ending a feed early, and it costs one
  request per app that reaches its end.
- The backfill holds no DB transaction while a store is being asked: it rolls back after
  loading targets and ends each app with a commit (`--apply`) or a rollback (dry-run).
- One app's failure does not end the backfill: an exception in its fetch or write rolls back
  that app only, is logged with `logger.exception`, and becomes an `error` row with every
  target unverified (`try/except → rollback` per app, as `src/AGENTS.md` prescribes). Apps
  committed earlier stay committed; the script then exits 1.
- Play contract check (issue #137): `scripts/check_play_contract.py` sends one first-page request
  per app in `playstore.contract_check.apps` (more only when a transient failure is retried) to the
  live store, prints one JSON line (`status`, and per app `reviews`, `filled`, `filled_ratio`,
  `failures`, `skipped`) as the last line of stdout, after the INFO log lines that the logging
  config's console handler also writes there (as for `crawl_reviews.py`), and exits `0` (holds),
  `1` (drift), `2` (usage: a bad argument, a config file that is missing or not YAML, or a
  `playstore.contract_check` or `global.delay_between_requests` value it cannot use; nothing is
  requested) or `3` (no answer read). Neither its output nor its logs carry review text, user
  names or raw bodies: counts, ratios, field, type and exception class names only. Proposed cadence, not set up anywhere: weekly, before a release, and whenever a Play
  crawl looks wrong (for example `app_version` or `reply_comment` suddenly empty for every review).
  What to compare for each failure:
  - `PlayRequestError: ...` (`inconclusive`, exit 3): no answer, so nothing is known about the
    format. Run again later. A persisting HTTP 429 means wait longer; a TLS failure points at the
    host's clock, CA store or proxy, not at Play. `... last: PlayGatewayError` is retried as
    throttling, as google-play-scraper 1.2.7 did, but Play did answer: if it persists across runs,
    treat it as possible drift and capture a body (below), since no live PlayGatewayError answer
    has been seen.
  - `PlayReviewsError: unusable request or redirect URL: <class>` (exit 1): fix
    `playstore.reviews_url` (scheme, host); if the configured URL is fine, Play redirected to a
    URL `requests` cannot follow, so compare the endpoint with what the Play web page uses now.
  - `PlayReviewsError: HTTP <4xx>`: Play rejected the request. Compare the request with what the
    Play web page sends now: `playstore.reviews_url`, `playstore.reviews_rpc_id`, and the `f.req`
    layout built by `request_form` (`_QUERY_KIND`, `_SORT_NEWEST`, `_FILTER_SLOTS`,
    `_APP_ID_KIND`, `_RPC_MODE`).
  - `PlayReviewsError: response does not start with ...`, `no wrb.fr ... entry`, `... answered
    without a payload`: the envelope moved. Compare `_RESPONSE_PREFIX`, `_RESPONSE_ENTRY` and the
    entry layout `["wrb.fr", rpc id, payload, ...]` in `parse_reviews_response`. These messages
    give only the body's length or the entry's element count and payload slot type, never its
    text, so capture a body (below) to see it.
  - `PlayReviewsError: malformed ... payload: reviews <type>` / `token slot <type>` /
    `token <type>` / a JSON or index error: the payload moved. Compare its decoding and payload
    `[0]` (the review list) and `[-2][-1]` (the next-page token) in `parse_reviews_response`.
  - `PlayReviewsError: malformed ... payload: item <n> <field> is <type>, expected ...`: a required
    field moved. Compare its `_REVIEW_FIELDS` position (`reviewId`, `score`, `at`).
  - `the first page has no reviews`: open the app's store page. If the app is gone, take it out of
    the check's `apps`; if it still has reviews, the review list moved (payload `[0]`).
  - `a full first page came without a next-page token`: the token slot moved (payload `[-2][-1]`
    in `parse_reviews_response`); the crawler and the backfill would stop after one page without
    an error. An app with exactly `page_size` reviews also gets this; catalog apps have thousands.
  - `at: <n> of <m> reviews have a time the client could not convert`: the raw `at` is still an
    int (the client checks only that) but `datetime.fromtimestamp` rejects it, so its unit or its
    position moved (`_REVIEW_FIELDS['at']`, epoch seconds). Milliseconds give a year far past 9999.
    The crawler and the backfill read `at` from the same place.
  - `at: <n> of <m> reviews are newer than the review before them, ...`: the page is not newest
    first, so the sort value in `request_form` (`_SORT_NEWEST`) or the `at` position moved. The
    backfill's stop rule depends on newest first.
  - `<field>: <n> of <m> values are <type>, expected <type>`: that field's `_REVIEW_FIELDS`
    position now holds something else.
  - `<field>: filled in <n> of <m> reviews, below the minimum ratio <r>`: that field's
    `_REVIEW_FIELDS` position most likely moved and reads None. If it is only a little below, the
    store's data may have shifted instead; measure again before lowering `min_filled_ratio`.
  - `replyContent/repliedAt: ... carry only one of the two`: the positions inside `[7]` moved
    (`replyContent` `(7, 1)`, `repliedAt` `(7, 2, 0)`).
  - `replyContent: <n> of <m> reviews older than <d> days replied, below the minimum ratio <r> for a
    reply app`: `[7]` moved, or the bank stopped replying; check replies on its store page before
    changing `reply_apps`. Only reviews older than `reply_min_age_days` count, since replies come
    days later; `skipped: replyContent ratio: no review older than <d> days ...` means the first
    page held only newer reviews (a burst of reviews), so the ratio was not judged on that run.
  The messages already name what moved. A body is for the next step, comparing positions: decode
  the `wrb.fr` payload and set its review arrays against `_REVIEW_FIELDS`, payload `[0]` and
  `[-2][-1]`. It holds real users' reviews and names, so capture it into a file only you can read,
  outside the work tree (so it cannot be committed), never paste it into an issue or PR, and
  delete it in the same session. Run this in a subshell or a fresh terminal, since it sets the
  umask:
  ```bash
  umask 077                                  # the file is readable by you only
  body=$(mktemp)                             # under $TMPDIR, else /tmp; never in the work tree
  PYTHONPATH=. uv run python - com.kbstar.kbbank > "$body" <<'EOF'
  import sys, requests, yaml
  from src.crawlers.playstore_reviews import play_reviews_settings, request_form
  config = yaml.safe_load(open('config/crawler_config.yml', encoding='utf-8'))
  s = play_reviews_settings(config)
  url = s.url_template.format(language=s.language, country=s.country)
  form = request_form(sys.argv[1], config['playstore']['contract_check']['page_size'], None, s.rpc_id)
  print(requests.post(url, data=form, timeout=s.timeout_seconds).text, end='')
  EOF
  # compare the review arrays in "$body" with _REVIEW_FIELDS and the payload layout here, then
  rm -f "$body"
  ```
- Logs in this package are Korean and use emoji markers (🍎 / 🤖 / ✅ / ❌); match that style.

### Testing Requirements
`tests/unit/test_appstore_rss.py` and `tests/integration/test_appstore_rss_integration.py` cover
`read_feed` and `AppStoreCrawler` over real HTTP against the
local `appstore_rss_server` (empty pages read past, `on_page` stop, failed request, app-metadata
entry, `max_reviews_per_app` stop, one empty app as a warning, gap pages, the empty-feed cutoff and
failed requests counting toward it, the count resetting) with Parquet writes off
(`crawl_config`). For issue #130 they also cover asking an empty page again (`answer_empty_first`),
the wait budget per read and per run, and the counts it leaves, JSON that is not a feed
(`answer_body`), reading back to the newest stored review and catching up a failed day
(`stored_reviews` commits `review_master_index` rows), holes filled the next day (an empty page, a
503), the newest App Store review as the boundary, empty apps without stored reviews staying out
of the cutoff, and the every-app-read-nothing backstop. `tests/unit/test_crawl_outcome.py` and
`tests/integration/test_crawl_outcome_integration.py` cover `playstore_failure` with Play review
dicts, `run_crawl` store selection and per-store failure, the pipeline CLI crawl step, and an
Airflow-style retry after the cutoff on the same day against the OCI dev bucket, `BatchLoader`
and `ReviewCleaningPipeline` (each review loaded once and cleansed once).
`tests/unit/test_crawl_reviews_cli.py` and `tests/integration/test_crawl_reviews_cli_integration.py`
cover `scripts/crawl_reviews.py` exit codes.
`tests/integration/test_crawler_consistency_integration.py` covers `save_daily_batch` only, against
the OCI dev bucket: the upload happens before
the `ingestion_batch` PENDING row, a failed upload (to a bucket that does not exist) opens no DB
session, a failed commit deletes the uploaded object, and empty records touch neither the bucket
nor the database. It drives `AppStoreCrawler` with stand-in records, so no test compares App
Store and Play Store output. `tests/integration/test_bronze_loading.py` covers the Parquet → DB handoff and
each store's `app_version` mapping into Bronze. `tests/unit/test_playstore_reviews.py` covers the Play
client over real HTTP against the local `play_reviews_server` (first, next, last and empty page,
HTTP errors, HTTP 429 / 5xx, dropped-connection and PlayGatewayError retries, the linear backoff, a
review quoting the PlayGatewayError name read at once, a TLS failure raised at once, timeout,
malformed bodies, reviews missing a required field or shifted by one position, a bad token, which
failures raise `PlayRequestError` and which stay plain `PlayReviewsError` (a URL `requests`
cannot use among the latter), error messages that never quote the body, transport errors named by
class only against `raw_answer_server` (a bad status line, a bad or out-of-step chunk-size line, a
503 or 404 with a body, a redirect loop or to another scheme, a PlayGatewayError body), field
extraction with
and without reply and version, and the default TLS context left alone on import, checked in a
fresh interpreter), and `tests/integration/test_playstore_reviews_integration.py` covers
`PlayStoreCrawler.run` over it (every app empty or failing fails
the store, one failed app is a warning, a review whose positions moved makes its app an error, a
page without reviews but with a token ends its app as an error, a later page failing keeps the
earlier reviews into Bronze, paging up to `reviews_per_app`, reviews into Bronze through the OCI
dev bucket with the catalog app name kept).
`tests/unit/test_app_version_backfill.py` and `tests/integration/test_app_version_backfill_integration.py`
cover the backfill: `fetch_appstore_versions`,
`fetch_playstore_versions` and `backfill_app_versions` run over real HTTP against the local
`appstore_rss_server` and `play_reviews_server` (conftest) and against committed rows
(`backfill_db`); Play paging decisions are also covered on their own through `scan_play_page`.
`tests/unit/test_backfill_app_version_cli.py` and
`tests/integration/test_backfill_app_version_cli_integration.py` cover the script.
`tests/unit/test_play_contract_check.py` covers the contract check against the local
`play_reviews_server` through `play_contract_config` (a full page, each `min_filled_ratio` field at
and just below its minimum with the exact ratio, a moved and a wrongly typed optional field, a
reply without its time and the reverse, a full page with and without a next-page token, a time
the client cannot convert, a page that is not newest first and one that is newest first across a
DST change, the reply ratio over reviews older than `reply_min_age_days` and its
skip on a page of new reviews, an empty page, a moved required field, HTTP 404, no answer after
the retries, the drift / inconclusive / ok precedence, the wait between apps only, and every
setting value it rejects or accepts at the edge). Review times in these tests are relative to the
current time, except the DST case's fixed instants around the 2026-11-01 New York change, which
no age rule reads, so no test depends on the date. `tests/unit/test_check_play_contract_cli.py` covers the
script's exit codes 0/1/2/3 (2 also for a null block, a missing file and a YAML error, 1 for an
unusable URL) and that its output and DEBUG logs carry no review text, user name or raw body, also
for an unpaired reply, a body without the prefix, reviews inline in the entry and transport
failures from `raw_answer_server`. No test runs the check against the live store. `tests/conftest.py` still defines
`mock_appstore_api`, but no test uses it, and it cannot run: it depends on the `requests_mock`
fixture of the requests-mock plugin, which is in neither `pyproject.toml` nor `uv.lock`. Using it
means adding that dev dependency first.

```bash
PYTHONPATH=. uv run pytest \
  tests/integration/test_crawler_consistency_integration.py tests/integration/test_bronze_loading.py \
  tests/unit/test_app_version_backfill.py tests/integration/test_app_version_backfill_integration.py \
  tests/unit/test_backfill_app_version_cli.py \
  tests/integration/test_backfill_app_version_cli_integration.py \
  tests/unit/test_appstore_rss.py tests/integration/test_appstore_rss_integration.py \
  tests/unit/test_playstore_reviews.py tests/integration/test_playstore_reviews_integration.py \
  tests/unit/test_crawl_outcome.py tests/integration/test_crawl_outcome_integration.py \
  tests/unit/test_crawl_reviews_cli.py tests/integration/test_crawl_reviews_cli_integration.py \
  tests/unit/test_play_contract_check.py \
  tests/unit/test_check_play_contract_cli.py -q
```
Database-backed tests need the Docker test database, and the re-run, Play Bronze and
`save_daily_batch` tests the OCI dev bucket (`TEST_OCI_BUCKET`, skipped with the reason when unset);
start and connect them as described in `tests/AGENTS.md` (Testing Requirements).

### Common Patterns
- App-id files are read with `read_app_ids()`, which skips blank lines and `#` comments.
- Review IDs are UUID v7 (`uuid6.uuid7`) so Bronze partitions stay time-ordered.
- Timestamps are timezone-aware UTC (`datetime.now(timezone.utc)`).

## Dependencies

### Internal
`src/utils/logger.py`, `src/utils/db_connector.py`, `src/utils/oci_storage_client.py`,
`src/utils/parquet_writer.py`, `src/schemas/parquet/app_review.py`,
`src/models/ingestion_batch.py`, `src/models/enums.py`, `config/app_ids/`,
`config/crawler_config.yml`.

### External
`requests`, `pyarrow`, `oci`, `uuid6`, `pyyaml`.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
