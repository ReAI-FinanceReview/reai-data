# Local Development Stack

This project runs its local infrastructure with Docker Compose using PostgreSQL only. Object storage is the OCI dev bucket `reai-dev`, reached with the VM's instance principal (see `docs/oci-object-storage.md`); there is no local object storage server. Python entrypoints run from the host with `uv run ...`.

## Start the stack

```bash
docker compose up -d
```

Services:

- PostgreSQL: `localhost:5432` (host port; see the override below)

### Publish PostgreSQL on another host port

If the host already uses 5432, move the published port with `POSTGRES_PORT` in
`.env`. The container keeps listening on 5432; only the published port moves.

An `.env` copied from an older template has no `POSTGRES_PORT` line and hardcodes
5432 in `DATABASE_URL`. Replace that `DATABASE_URL` line with the template's
`POSTGRES_PORT` and `DATABASE_URL` lines first.

```bash
[ -f .env ] || cp .env.local.example .env
# edit the existing line in .env: POSTGRES_PORT=5434
grep -c '^POSTGRES_PORT=' .env   # must print 1
docker compose up -d
```

Keep exactly one `POSTGRES_PORT` line, above `DATABASE_URL`. A second line appended
at the end is the one Compose publishes with, while `DATABASE_URL` has already
taken the first; `scripts/bootstrap_db.py` refuses to run when the two disagree.

Set it in `.env`, not as a one-off prefix such as
`POSTGRES_PORT=5434 docker compose up -d`. Compose reads `.env` from the project
directory, and `DATABASE_URL` in the same file reads
`localhost:${POSTGRES_PORT:-5432}`, which `python-dotenv` resolves from the
`POSTGRES_PORT` line above it. One line moves the container and the host-side
connection string together. A prefix reaches Compose only, so the app would still
resolve 5432. That matters more than convenience: `scripts/bootstrap_db.py` opens
with `DROP SCHEMA public CASCADE`, and a `DATABASE_URL` left pointing at 5432
would aim it at whatever service made you move the port in the first place. A
`POSTGRES_PORT` exported in your shell overrides `.env` for Compose and the app
alike.

`POSTGRES_PORT` takes a bare port number, because it also fills the port in
`DATABASE_URL`. The bind address has its own variable.

Without `POSTGRES_HOST_IP` the mapping publishes on all interfaces, so anyone who
can reach the host can reach the database with the credentials this file
documents. To publish on loopback only, add this to `.env`:

```bash
POSTGRES_HOST_IP=127.0.0.1
```

Only Compose reads `POSTGRES_HOST_IP`; the app keeps connecting to `localhost`.

`docker-compose.test.yml` has its own separate override, `TEST_POSTGRES_PORT`,
which `tests/conftest.py` also uses to build the test database URL. The app's own
component variable is `DB_PORT` (`src/utils/db_connector.py`), used only when
`DATABASE_URL` is absent -- three variables, three owners, no overlap.

## Configure the app

Create a local env file from `.env.local.example`, unless you already made one
for the port override above.

```bash
[ -f .env ] || cp .env.local.example .env
uv sync
```

Key values in `.env.local.example`:

- `POSTGRES_PORT=5432`
- `DATABASE_URL=postgresql+psycopg2://reai:reai@localhost:${POSTGRES_PORT:-5432}/reai`
- `OCI_BUCKET=reai-dev` (no keys: the client authenticates as the VM; never the production bucket)

## Bootstrap the database

Use the bootstrap command instead of manually applying `schema_v4.sql`, `app_service_data.sql`, `apps_data.sql`, and `app_metadata_data.sql`.

```bash
PYTHONPATH=. uv run python scripts/bootstrap_db.py
```

This command is intentionally local-development oriented:

- it resets the `public` schema, after checking that the server carries an allowed reset marker (below)
- reapplies the immutable `schema_v4.sql` Alembic baseline
- stamps the Alembic baseline revision and applies migrations to `head`
- loads required reference seed data from `app_service_data.sql`, `apps_data.sql`, and `app_metadata_data.sql`
- verifies the expected seed counts before returning success

Schema migration commands and reference-data ownership are documented in `docs/schema-management.md`.

### Database reset marker

`scripts/bootstrap_db.py` and the test session both open with `DROP SCHEMA public CASCADE`. Before
that statement they read `SHOW cluster_name` on the same connection and stop unless the server
carries a reset marker (#113, `src/utils/reset_guard.py`). The test session also checks once in
`test_db_url`, before any test gets the URL, so a test that does not drop the schema itself (one that
calls bootstrap, or runs a pipeline step through `DATABASE_URL`) cannot reach such a server either:

| Server | `cluster_name` | Bootstrap | Test session |
|---|---|---|---|
| `docker-compose.yml` (`postgres`) | `reai-dev` | allowed | refused: it holds development data |
| `docker-compose.test.yml` (`test-postgres`), the CI service | `reai-test` | allowed | allowed |
| anything else, including a server with no `cluster_name` | | refused | refused |

The check looks at the server, not at the settings that named it, so it also catches a
`DATABASE_URL` that points somewhere else because `POSTGRES_PORT` was set only on a command line or
in another shell, or because an older `.env` hardcodes 5432. `--database-url` does not skip it.
`cluster_name` can only be set when the server starts, so a session cannot change it.

A container created before #113 has no `cluster_name` and is refused. Recreate it once; the named
volume keeps its data:

```bash
docker compose up -d postgres                                   # Compose sees the new command and recreates the container
docker compose exec postgres psql -U reai -d reai -c 'SHOW cluster_name'                  # reai-dev
docker compose -f docker-compose.test.yml up -d test-postgres
docker compose -f docker-compose.test.yml exec test-postgres psql -U testuser -d testdb -c 'SHOW cluster_name'   # reai-test
```

A test container started with `docker run` needs the marker on its command line, for example
`docker run -d -p 127.0.0.1:5436:5432 -e POSTGRES_USER=testuser -e POSTGRES_PASSWORD=testpass -e POSTGRES_DB=testdb pgvector/pgvector:pg17 postgres -c cluster_name=reai-test`.
A PostgreSQL outside Docker that you mean to use as a throwaway dev database is marked with
`ALTER SYSTEM SET cluster_name = 'reai-dev';` and a restart. Never mark a server whose data you
want to keep.

## Run the minimum ETL flow

```bash
PYTHONPATH=. uv run python scripts/crawl_reviews.py
PYTHONPATH=. uv run python scripts/load_reviews.py
PYTHONPATH=. uv run python scripts/cleanse_reviews.py --date YYYY-MM-DD
```

Notes:

- `crawl_reviews.py` uploads Bronze Parquet batches to the OCI dev bucket and registers `ingestion_batch` rows.
- `load_reviews.py` consumes those pending batches into PostgreSQL.
- Replace `YYYY-MM-DD` with the Bronze partition date you actually crawled, or use a shell expression such as `$(date -I)` for today's partition.
- Gold analyze/aggregate steps require a real `OPENAI_API_KEY`.

## Prove backend datamart serving readiness

After the minimum ETL flow and Gold analysis have completed for a date, run the
real pipeline entrypoint for the backend-facing mart step:

```bash
PYTHONPATH=. uv run python scripts/run_pipeline.py --steps gold,aggregate --target-date YYYY-MM-DD
```

For a PR-safe PostgreSQL proof that does not require live store or LLM access,
run the focused contract suite against the Docker test database:

```bash
docker compose -f docker-compose.test.yml up -d test-postgres
TEST_DATABASE_URL="${TEST_DATABASE_URL:-postgresql://testuser:testpass@localhost:5433/testdb}" \
PYTHONPATH=. uv run pytest tests/unit/test_backend_datamart_contract.py \
  tests/integration/test_backend_datamart_contract_integration.py -q
```

This suite seeds upstream analyzed review rows, invokes the real `aggregate`
step dispatcher, and asserts generated rows plus backend-facing semantics in:

- `fact_service_review_daily`
- `fact_service_aspect_daily`
- `fact_category_radar_scores`
- `srv_daily_review_list`

## Manual live crawl smoke evidence

For release evidence, keep live crawl proof separate from PR automation because
store responses and LLM credentials can be externally flaky. Record:

- crawl command used
- source/service target
- timestamp
- `target_date`
- row counts for all four backend-facing mart tables
- failures or caveats

Use this SQL shape for the row-count evidence:

```sql
SELECT 'fact_service_review_daily' AS table_name, COUNT(*) FROM fact_service_review_daily WHERE date = :target_date
UNION ALL
SELECT 'fact_service_aspect_daily', COUNT(*) FROM fact_service_aspect_daily WHERE date = :target_date
UNION ALL
SELECT 'fact_category_radar_scores', COUNT(*) FROM fact_category_radar_scores WHERE date = :target_date
UNION ALL
SELECT 'srv_daily_review_list', COUNT(*) FROM srv_daily_review_list WHERE date = :target_date;
```

## Verify results

- DataGrip / PostgreSQL:
  - `select count(*) from ingestion_batch;`
  - `select processing_status, count(*) from review_master_index group by 1 order by 1;`
- OCI Console (Object Storage, bucket `reai-dev`) or `OCIStorageClient().list_objects(...)`:
  - Bronze objects under `bronze/app_reviews/...`
  - Silver objects under `silver/reviews/...`

## Stop the stack

```bash
docker compose down
```

To remove persisted local data as well:

```bash
docker compose down -v
```

## Scope note

Airflow is intentionally out of scope for this compose file. Add it separately once the local infra-only workflow is stable.
