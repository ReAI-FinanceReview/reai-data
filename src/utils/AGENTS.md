<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# src/utils

## Purpose
Shared infrastructure used by every pipeline stage: logging, database sessions, object storage,
Parquet IO, environment-aware path resolution, and the Alembic revision guard. Nothing here knows about reviews — these modules
stay domain-agnostic so stage code can depend on them without coupling.

## Key Files

| File | Description |
|------|-------------|
| `logger.py` | Singleton `Logger` loading `config/logging_config.yml`; creates `logs/{crawler,error,debug}` and falls back to `basicConfig` if the YAML fails. Public entry: `get_logger(name)` |
| `db_connector.py` | `DatabaseConnector(config_path)` — builds the SQLAlchemy engine from `DATABASE_URL`, exposes `get_session()`, `get_autocommit_connection()`, `create_tables(base)` |
| `oci_storage_client.py` | `OCIStorageClient` (OCI Python SDK, instance principal): `list_objects` (every page, `LIST_PAGE_SIZE` per call), `get_parquet`, `put_parquet` (Snappy, overwrites), `delete_object` (404 for a missing object). Bucket from `OCI_BUCKET`, optional key prefix from `OCI_OBJECT_PREFIX`; the namespace is read with `GetNamespace`. Setup and policy: `docs/oci-object-storage.md` |
| `parquet_writer.py` | `ParquetWriter`: `write_batch`, `write_single`, `append_to_partition`, `list_partitions`, `get_partition_stats`, plus `read_parquet_to_schemas()` for reading back into Pydantic models |
| `path_resolver.py` | `PathResolver` with `${VARIABLE}` substitution over `config/paths.yml`; helpers `get_resolver()`, `resolve_path()`, `get_medallion_paths()` |
| `file_manager.py` | Local filesystem helper (`ensure_directories`, `get_output_path`, `save_reviews`, `backup_file`, `list_files`, `cleanup_old_files`) for the legacy CSV output path |
| `data_processor.py` | `DataProcessor` static methods over plain dicts and DataFrames: `flatten_entry`, `normalize_appstore_review`, `normalize_playstore_review`, `create_unified_dataframe`, `clean_text`, `extract_app_info`. It imports `Review` for typing only and never builds ORM rows |
| `schema_guard.py` | `require_revision(session, rev, runbook=DEFAULT_RUNBOOK)` raises `SchemaRevisionError` unless the database (its `alembic_version`, read through the caller's session and transaction) is at `rev` or a descendant in this checkout's `alembic/versions`; the message names `alembic upgrade head` (`UPGRADE_COMMAND`) and the runbook (`docs/schema-management.md` by default). A missing `alembic_version` table, an empty one, or a revision this checkout does not know also raise; the table check runs first, so the caller's transaction is not aborted. Used by the cleanse step and the Silver backfill for revision `20261215_0004` |
| `__init__.py` | Package version marker only (`1.0.0`) — import modules directly |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- These modules must not import from `src/crawlers/`, `src/gold/`, `src/loaders/`, or
  `src/processing/`. Utilities depend downward only (`src/models/`, `src/schemas/`).
- `PathResolver` resolves `config/paths.yml`, but no production code uses it — only
  `tests/unit/test_path_resolver.py`. Object keys are built at their call sites
  (`BaseCrawler.save_daily_batch` in `src/crawlers/base_crawler.py`, `load_bronze_parquet` and
  `write_silver_parquet` in `src/processing/cleanse.py`) in the
  bucket named by `OCI_BUCKET`; the crawler's Bronze key and the cleanse step's Bronze prefix must
  stay in agreement. Do not hardcode local filesystem paths such as `data/` or `/mnt/nas/...`.
- `OCIStorageClient` authenticates only with the VM's instance principal: there is no key file,
  config file or credential setting, and no other backend. The constructor builds the signer, which
  asks the metadata service (169.254.169.254) for a certificate, so never build a client at import
  time or in a unit test. Without `OCI_BUCKET` (or a `bucket` argument), or with a non-empty
  `OCI_OBJECT_PREFIX` that does not end in `/`, it raises `ValueError` before any request. The instance principal reaches every bucket the VM's policy allows, the
  production bucket included, so point `OCI_BUCKET` at the dev bucket for anything but production.
- The SDK's default retry strategy applies (no `retry_strategy` is passed): up to 8 attempts within
  600 s on connection errors, timeouts, 409 IncorrectState and LockConflict, 429 and 5xx other than
  501. `put_parquet` sends the whole file as bytes, so every retry sends the same body.
- `logger.py` reads `config/logging_config.yml`, not `config/logging.yml`; the latter is an
  unreferenced duplicate.
- The logger is a module-level singleton instantiated at import time and creates log directories as
  a side effect — keep that in mind when writing tests that assert on the filesystem.
- `file_manager.py` and `data_processor.py` serve the older CSV/DataFrame path; new work should go
  through `parquet_writer.py` + `oci_storage_client.py`.

### Testing Requirements
```bash
PYTHONPATH=. uv run pytest tests/unit/test_path_resolver.py tests/unit/test_parquet_writer.py tests/unit/test_oci_storage_client.py \
  tests/integration/test_oci_storage_client_integration.py -q
PYTHONPATH=. uv run pytest tests/integration/test_schema_guard.py -q
```
`tests/integration/test_schema_guard.py` needs the test database: it changes `alembic_version`
inside the test's rolled-back transaction.
`tests/conftest.py` provides `temp_dir`, `temp_parquet_dir`, and `temp_bronze_dir` so tests write to
throwaway directories instead of the configured medallion paths. The client's integration tests use
`oci_dev_storage` (the dev bucket named by `TEST_OCI_BUCKET`, under a prefix of each test's own) and
skip with the reason when it is unset; `tests/integration/oci_storage_smoke.py` is the manual smoke
check (see `docs/oci-object-storage.md`).

### Common Patterns
- `get_logger(__name__)` at module scope in every consumer.
- Sessions are opened by the caller and closed in `finally`; `DatabaseConnector` does not manage
  transaction scope for you.
- Environment reads use `os.getenv(NAME, default)` with the default documented in `.env.example`.

## Dependencies

### Internal
`config/logging_config.yml`, `config/paths.yml`, `src/schemas/parquet/`, `src/models/review.py`,
`alembic/versions/` (the revision graph `schema_guard.py` walks).

### External
`sqlalchemy`, `psycopg2-binary`, `oci`, `pyarrow`, `pandas`, `pyyaml`, `python-dotenv`, `alembic`
(`schema_guard.py` reads the revision graph).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
