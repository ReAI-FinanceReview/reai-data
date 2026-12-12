"""OCIStorageClient against the OCI dev bucket (Issue #149).

Every test here uses ``oci_dev_storage``: the dev bucket named by ``TEST_OCI_BUCKET``,
authenticated with the VM's instance principal, under a prefix of the test's own that is emptied
afterwards. Without ``TEST_OCI_BUCKET`` the tests skip with that reason. Nothing is mocked; what
the client stored is checked through the plain OCI SDK client (``oci_dev_storage``) as well as
through the client itself.

The test that needs no bucket (a missing ``OCI_BUCKET`` fails before any request) is in
``tests/unit/test_oci_storage_client.py``.
"""
import io

import oci
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.utils import oci_storage_client
from src.utils.oci_storage_client import OCIStorageClient

BRONZE_KEY = 'bronze/app_reviews/year=2026/month=03/day=04/appstore_20260304_000000_000000.parquet'


def _texts(table: pa.Table) -> list:
    return table.column('review_text').to_pylist()


def test_put_parquet_writes_snappy_parquet_under_the_prefix_and_get_parquet_reads_it(oci_dev_storage):
    client = OCIStorageClient()

    client.put_parquet(BRONZE_KEY, pa.table({'review_text': ['로그인이 풀려요', 'fast now']}))

    assert oci_dev_storage.object_names() == [oci_dev_storage.prefix + BRONZE_KEY]
    assert _texts(client.get_parquet(BRONZE_KEY)) == ['로그인이 풀려요', 'fast now']
    stored = oci_dev_storage.client.get_object(
        oci_dev_storage.namespace, oci_dev_storage.bucket, oci_dev_storage.prefix + BRONZE_KEY
    ).data.content
    assert pq.ParquetFile(io.BytesIO(stored)).metadata.row_group(0).column(0).compression == 'SNAPPY'


def test_put_parquet_overwrites_the_object_at_the_same_key(oci_dev_storage):
    client = OCIStorageClient()
    key = 'silver/reviews/app_id=app-1/dt=2026-03-04/refined.parquet'

    client.put_parquet(key, pa.table({'review_text': ['first']}))
    client.put_parquet(key, pa.table({'review_text': ['second', 'third']}))

    assert _texts(client.get_parquet(key)) == ['second', 'third']
    assert oci_dev_storage.keys() == [key]


def test_list_objects_reads_every_page_and_returns_keys_without_the_object_prefix(oci_dev_storage, monkeypatch):
    monkeypatch.setattr(oci_storage_client, 'LIST_PAGE_SIZE', 2)  # five objects take three pages
    client = OCIStorageClient()
    day_prefix = 'bronze/app_reviews/year=2026/month=03/day=04/'
    keys = [f'{day_prefix}appstore_{number}.parquet' for number in range(5)]
    other_day = 'bronze/app_reviews/year=2026/month=03/day=05/appstore_0.parquet'
    for key in [*keys, other_day]:
        client.put_parquet(key, pa.table({'review_text': [key]}))

    assert sorted(client.list_objects(day_prefix)) == keys
    assert client.list_objects('bronze/app_reviews/year=2026/month=03/day=06/') == []
    assert sorted(oci_dev_storage.keys()) == sorted([*keys, other_day])


def test_object_prefix_keeps_clients_with_different_prefixes_apart(oci_dev_storage):
    first = OCIStorageClient(object_prefix=f'{oci_dev_storage.prefix}first/')
    second = OCIStorageClient(object_prefix=f'{oci_dev_storage.prefix}second/')

    first.put_parquet(BRONZE_KEY, pa.table({'review_text': ['first']}))
    second.put_parquet(BRONZE_KEY, pa.table({'review_text': ['second']}))

    assert first.list_objects('bronze/') == [BRONZE_KEY] == second.list_objects('bronze/')
    assert _texts(first.get_parquet(BRONZE_KEY)) == ['first']
    assert _texts(second.get_parquet(BRONZE_KEY)) == ['second']
    assert sorted(oci_dev_storage.object_names()) == [
        f'{oci_dev_storage.prefix}first/{BRONZE_KEY}',
        f'{oci_dev_storage.prefix}second/{BRONZE_KEY}',
    ]


def test_delete_object_removes_the_object(oci_dev_storage):
    client = OCIStorageClient()
    client.put_parquet(BRONZE_KEY, pa.table({'review_text': ['orphan']}))

    client.delete_object(BRONZE_KEY)

    assert client.list_objects('bronze/') == []
    assert oci_dev_storage.object_names() == []


@pytest.mark.parametrize('operation', ['get_parquet', 'delete_object'])
def test_a_missing_object_fails_with_404(oci_dev_storage, operation):
    client = OCIStorageClient()

    with pytest.raises(oci.exceptions.ServiceError) as raised:
        getattr(client, operation)('bronze/app_reviews/missing.parquet')

    assert raised.value.status == 404
