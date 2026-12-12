#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Manual smoke check of OCI Object Storage through OCIStorageClient (Issue #149).

Not a pytest module (the name does not start with ``test_``), so no test run sends it to a
bucket. Run it by hand on the VM when the buckets, the dynamic group or the policy change, outside
the Claude Code sandbox: the instance principal fetches its certificate from the metadata service
at 169.254.169.254, which a sandboxed command cannot reach.

    .venv/bin/python -I tests/integration/oci_storage_smoke.py --bucket <dev bucket>
    .venv/bin/python -I tests/integration/oci_storage_smoke.py --bucket <production bucket> \\
        --expect-version-delete-denied

It writes, overwrites, reads, lists one object per page and deletes, all under a prefix of this
run's own: ``reai-test-<uuid>/`` in the dev bucket, whose lifecycle rule deletes what a failed run
leaves, or ``reai-smoke-<uuid>/`` with ``--expect-version-delete-denied``. Without that flag a
bucket whose versioning is not ``Disabled`` is refused before anything is written. With it the
bucket must be versioned, and permanently deleting one of this run's previous object versions must
be refused; those versions stay until the bucket's lifecycle rule removes them. The production
smoke is run by a person, not by an agent (docs/oci-object-storage.md).

Exit codes: 0 every check passed, 1 a check failed, 2 the bucket was refused or the arguments are
wrong (argparse).
"""
import argparse
import sys
from pathlib import Path

# The project is not installed as a package, so put the repo root on sys.path for `src.*`
# (also under `python -I`), as scripts/cleanse_reviews.py does.
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import oci  # noqa: E402
import pyarrow as pa  # noqa: E402
from uuid6 import uuid7  # noqa: E402

from src.utils import oci_storage_client  # noqa: E402
from src.utils.oci_storage_client import OCIStorageClient  # noqa: E402

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2


class SmokeFailure(Exception):
    """A smoke check did not hold."""


def check(condition: bool, what: str) -> None:
    if not condition:
        raise SmokeFailure(what)
    print(f"OK   {what}")


def _texts(table: pa.Table) -> list:
    return table.column('review_text').to_pylist()


def _object_checks(storage: OCIStorageClient) -> None:
    """Write, overwrite, read, list one object per page, delete."""
    key = 'smoke/object.parquet'
    storage.put_parquet(key, pa.table({'review_text': ['first']}))
    check(_texts(storage.get_parquet(key)) == ['first'], 'write, then read back')
    storage.put_parquet(key, pa.table({'review_text': ['second']}))
    check(_texts(storage.get_parquet(key)) == ['second'], 'overwrite, then read the new content')

    keys = [key, *(f'smoke/page/{number}.parquet' for number in range(3))]
    for page_key in keys[1:]:
        storage.put_parquet(page_key, pa.table({'review_text': [page_key]}))
    oci_storage_client.LIST_PAGE_SIZE = 1
    check(sorted(storage.list_objects('smoke/')) == sorted(keys), f'list {len(keys)} objects, one per page')

    for each in keys:
        storage.delete_object(each)
    check(storage.list_objects('smoke/') == [], 'delete, then an empty list')


def _version_delete_check(sdk, namespace: str, bucket: str, prefix: str) -> None:
    """Permanently deleting one of this run's previous object versions must be refused."""
    versions = oci.pagination.list_call_get_all_results(
        sdk.list_object_versions, namespace, bucket, prefix=prefix
    ).data
    previous = [version for version in versions if not version.is_delete_marker]
    check(bool(previous), f'the deletes left {len(previous)} previous versions under {prefix}')
    target = previous[0]
    try:
        sdk.delete_object(namespace, bucket, target.name, version_id=target.version_id)
    except oci.exceptions.ServiceError as exc:
        check(exc.status in (403, 404), f'permanent version delete refused ({exc.status} {exc.code})')
        return
    raise SmokeFailure(f'permanent delete of version {target.version_id} of {target.name} succeeded')


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='OCI Object Storage smoke check (manual, instance principal)')
    parser.add_argument('--bucket', required=True, help='bucket to check')
    parser.add_argument(
        '--expect-version-delete-denied', action='store_true',
        help='the bucket is the versioned production bucket; also check that a permanent version '
             'delete is refused',
    )
    args = parser.parse_args(argv)

    signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
    sdk = oci.object_storage.ObjectStorageClient(
        {'region': signer.region, 'tenancy': signer.tenancy_id}, signer=signer
    )
    namespace = sdk.get_namespace().data
    versioning = sdk.get_bucket(namespace, args.bucket).data.versioning
    disabled = oci.object_storage.models.Bucket.VERSIONING_DISABLED
    if args.expect_version_delete_denied and versioning == disabled:
        print(f"REFUSED {args.bucket}: --expect-version-delete-denied needs a versioned bucket, "
              f"but its versioning is {versioning!r}", file=sys.stderr)
        return EXIT_REFUSED
    if not args.expect_version_delete_denied and versioning != disabled:
        print(f"REFUSED {args.bucket}: its versioning is {versioning!r}, not {disabled!r}; only the "
              f"production bucket is versioned, and it needs --expect-version-delete-denied", file=sys.stderr)
        return EXIT_REFUSED

    prefix = f"{'reai-smoke-' if args.expect_version_delete_denied else oci_storage_client.DEV_TEST_PREFIX}{uuid7().hex}/"
    print(f"bucket {args.bucket} (versioning {versioning}), prefix {prefix}")
    storage = OCIStorageClient(bucket=args.bucket, object_prefix=prefix)
    try:
        _object_checks(storage)
        if args.expect_version_delete_denied:
            _version_delete_check(sdk, namespace, args.bucket, prefix)
    except SmokeFailure as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return EXIT_FAILED
    finally:
        for key in storage.list_objects(''):  # what a failed check left behind
            storage.delete_object(key)
    print('smoke passed')
    return EXIT_OK


if __name__ == '__main__':
    sys.exit(main())
