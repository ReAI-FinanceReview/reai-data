# OCI Object Storage

The pipeline keeps Bronze and Silver review Parquet in OCI Object Storage and talks to it through
the native API with the OCI Python SDK (`oci`). There is no S3 compatibility layer and no local
object storage server: development and tests use a dev bucket, production uses its own bucket.
This repository is public, so this document names no OCID, namespace or tenancy detail.

## Client

`src/utils/oci_storage_client.py` holds `OCIStorageClient`, the only code that touches object
storage. The crawler (`src/crawlers/base_crawler.py`), the loader (`src/loaders/batch_loader.py`)
and the cleanse step (`src/processing/cleanse.py`) call its four methods:

| Method | Behavior |
|---|---|
| `list_objects(prefix)` | Every key under the prefix, reading page after page (`LIST_PAGE_SIZE` objects per call, following `next_start_with`) |
| `get_parquet(key)` | Reads the object into a PyArrow table |
| `put_parquet(key, table)` | Writes Snappy-compressed Parquet, replacing an existing object at that key |
| `delete_object(key)` | Deletes the object; a missing object is a 404 `oci.exceptions.ServiceError` |

| Setting | Meaning |
|---|---|
| `OCI_BUCKET` | Bucket name, required. Development and local runs use `reai-dev` (`.env.example`, `.env.local.example`); only the production deployment gives the production bucket |
| `OCI_OBJECT_PREFIX` | Optional prefix put in front of every key and removed from listed keys. The test fixture sets it to isolate each test; leave it unset otherwise |
| `TEST_OCI_BUCKET` | Read by the test fixture only, never by the client (see Tests) |

The namespace is not a setting: the client reads it with `GetNamespace`, which needs no policy
and so also confirms that authentication works. No `retry_strategy` is passed, so the SDK's default
retry strategy applies to every call (up to 8 attempts within 600 seconds, on connection errors,
timeouts, HTTP 409 IncorrectState and LockConflict, 429 and 5xx other than 501).

## Authentication: instance principal

The client authenticates only as the VM it runs on:

```python
signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
config = {'region': signer.region, 'tenancy': signer.tenancy_id}
client = oci.object_storage.ObjectStorageClient(config, signer=signer)
```

The VM is the only member of a dynamic group. The signer fetches a short-lived certificate from the
instance metadata service and renews it before it expires, so there is no API key, config file or
secret on the VM or in this repository, and there is no other way to authenticate (running outside
this VM is out of scope). The constructor builds the signer, which calls the metadata service, so
a client is never built at import time; without `OCI_BUCKET` the constructor raises `ValueError`
before any request.

## Buckets and policy

Both buckets are in one compartment in the home region.

| Bucket | Used by | Versioning | Lifecycle rule |
|---|---|---|---|
| `reai-dev` | Development, local runs, tests, the dev smoke check | Disabled | Objects whose names start with `reai-test-` are deleted after one day (a safety net for what a test could not delete) |
| Production bucket | The production pipeline only | Enabled | Previous object versions are deleted after 30 days |

The policy gives the dynamic group, per bucket:

| Scope | Granted | Withheld |
|---|---|---|
| Dev bucket | `manage objects` | Nothing |
| Production bucket | `manage objects` | `OBJECT_VERSION_DELETE` (permanently deleting a previous version) and `OBJECT_UPDATE_TIER` (changing the storage tier) |
| Compartment | `read buckets`, so the test fixture and the smoke check can read a bucket's versioning | |
| Object Storage service | `manage object-family` in the compartment, so the lifecycle rules can run | |

The pipeline itself needs `OBJECT_INSPECT` (list), `OBJECT_READ` (get), `OBJECT_CREATE` and
`OBJECT_OVERWRITE` (put; Silver objects are overwritten) and `OBJECT_DELETE` (the crawler removes
an object it uploaded when registering its batch fails).

## Security boundary

| Level | What it stops | What it does not stop |
|---|---|---|
| IAM, enforced by OCI | Any principal other than this VM; access outside the two buckets; permanent deletion of production object versions and tier changes | Anything done on the VM within the policy |
| The VM, kept by rules only | Nothing by itself | The instance principal belongs to the whole VM: every user, process and container that reaches the metadata service, development agents included, can write and delete current objects in both buckets |

What limits the VM-level gap:

- Agents and tests never point `OCI_BUCKET` or `TEST_OCI_BUCKET` at the production bucket.
- The test fixture and the dev smoke check refuse, before writing anything, a bucket whose
  versioning is not `Disabled`; only the production bucket is versioned.
- Overwritten or deleted production objects stay recoverable as previous versions for 30 days, and
  the policy does not let the VM purge them.
- The production smoke check is run by a person, not by an agent.
- Containers that do not use object storage are kept away from the metadata service by the
  deployment (#151).

## Tests

The `oci_dev_storage` fixture in `tests/conftest.py` gives a test the dev bucket:

- It reads the bucket from `TEST_OCI_BUCKET`, kept apart from `OCI_BUCKET` so an app setting aimed at
  production never reaches a test. `tests/conftest.py` does not read `.env`, so export it in the
  shell.
- Unset, the test skips and `pytest -rs` shows why. CI has no OCI credentials, so there it always
  skips.
- Set but unusable (no certificate, no access to the bucket), the test fails rather than skips.
- A bucket whose versioning is not `Disabled` (`Enabled`, or `Suspended`, which still keeps
  versions) fails the test before anything is written.
- It exports `OCI_BUCKET` and `OCI_OBJECT_PREFIX=reai-test-<uuid>/`, a prefix of the test's own, and
  deletes every object under that prefix afterwards.
- Every other test runs with `OCI_BUCKET` and `OCI_OBJECT_PREFIX` set empty (an autouse fixture in
  `tests/conftest.py`). `DatabaseConnector` loads `.env` without overriding set keys, so an app
  `OCI_BUCKET` from `.env` or the shell never reaches a test, and a client built without the
  fixture raises `ValueError` before any request.

Every test that uses the fixture lives in `tests/integration/`; the guard in
`tests/unit/conftest.py` stops a unit run that collects one. The client's own tests are in
`tests/integration/test_oci_storage_client_integration.py` (write, overwrite and read, a list
over several pages, prefix isolation, delete, 404 for a missing object); the crawler, loader,
cleanse and crawl-step tests that store Parquet use the same fixture. Nothing replaces the storage
client in these tests; an upload failure is produced with a bucket name that does not exist.

The certificate comes from a link-local address that commands inside the Claude Code sandbox
cannot reach, so run the object storage tests outside the sandbox. A metadata-service timeout
inside it is not an authentication failure.

```bash
TEST_OCI_BUCKET=reai-dev PYTHONPATH=. uv run pytest -rs tests/integration/test_oci_storage_client_integration.py
TEST_OCI_BUCKET=reai-dev ./tests/run.sh integration
```

The second line also needs the test database (`tests/AGENTS.md`, Testing Requirements).

## Smoke check

`tests/integration/oci_storage_smoke.py` is a manual check, not a pytest module. Run it when the
buckets, the dynamic group or the policy change:

```bash
PYTHONPATH=. uv run python tests/integration/oci_storage_smoke.py --bucket reai-dev
PYTHONPATH=. uv run python tests/integration/oci_storage_smoke.py --bucket <production bucket> --expect-version-delete-denied
```

| Check | Dev bucket | Production bucket (`--expect-version-delete-denied`) |
|---|---|---|
| Versioning | Must be `Disabled`, or the run is refused before writing (exit 2) | Must be versioned, or the run is refused (exit 2) |
| Write, overwrite, read, list one object per page, delete | Yes, under `reai-test-<uuid>/` | Yes, under `reai-smoke-<uuid>/` |
| Permanently deleting one of the run's previous versions is refused | Not run | Yes |

It exits 0 when every check passes and 1 when one fails. The production run leaves the previous
versions of its objects, which the lifecycle rule removes after 30 days. Only a person runs the
production line.

## Troubleshooting

| Symptom | Check |
|---|---|
| No certificate (metadata service error or timeout) | Inside the Claude Code sandbox the metadata service is out of reach: run outside it. In a container, check that the route to the metadata service is open |
| `NotAuthenticated` (401) | A certificate was being rotated or expired; run again shortly |
| `GetNamespace` works but every other call is 404 `NotAuthorizedOrNotFound` | The dynamic group's matching rule, and the dynamic group, bucket and compartment names in the policy; a new policy can take a minute or two to apply |
| The production smoke check could purge a version | The policy's `OBJECT_VERSION_DELETE` exclusion for the production bucket |

## Data written before the switch

Bronze objects written before this change lived in a local object storage server that no longer
exists, and they were not copied to OCI. Development `storage_path` rows that point at them cannot
be read; re-crawl a date before cleansing it again.
