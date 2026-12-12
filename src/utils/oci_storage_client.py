# -*- coding: utf-8 -*-
"""OCI Object Storage client (OCI Python SDK, instance principal authentication)."""
import io
import os
from typing import List

import oci
import pyarrow as pa
import pyarrow.parquet as pq

from src.utils.logger import get_logger

logger = get_logger(__name__)
_UNSET = object()

# Objects asked for per ListObjects call. The service may return fewer, and `next_start_with`
# names where the next page starts. Tests lower it so that a few objects span several pages.
LIST_PAGE_SIZE: int = 1000

# Object name prefix that the dev bucket's lifecycle rule deletes after one day
# (docs/oci-object-storage.md). Tests and the dev smoke run write only under a prefix starting with it.
DEV_TEST_PREFIX: str = 'reai-test-'


class OCIStorageClient:
    """OCI Object Storage 클라이언트. 인증은 instance principal 하나뿐이다.

    VM 의 인스턴스 메타데이터 서비스에서 받은 인증서로 요청에 서명하므로 키 파일이나 자격 증명
    설정이 없다. 권한은 dynamic group 과 버킷별 정책이 정한다(docs/oci-object-storage.md).
    signer 와 SDK 클라이언트는 생성자에서만 만든다(import 시점에는 만들지 않음).

    설정 우선순위:
        1. 생성자 파라미터
        2. OCI_BUCKET(필수), OCI_OBJECT_PREFIX(선택, 모든 키 앞에 붙는 prefix. 시험 격리용. 비어 있지 않으면 '/' 로 끝나야 함)

    재시도는 SDK 기본값을 따른다: 이 클래스가 부르는 Object Storage 작업은 재시도 전략을 주지
    않으면 `oci.retry.DEFAULT_RETRY_STRATEGY`(최대 8회, 합계 600초. 연결 오류와 타임아웃, 409 IncorrectState·LockConflict, 429, 501 을 뺀 5xx)를 쓴다.
    """

    def __init__(
        self,
        bucket: str | None | object = _UNSET,
        object_prefix: str | None | object = _UNSET,
    ):
        self.bucket = os.environ.get('OCI_BUCKET') if bucket is _UNSET else bucket
        if not self.bucket:
            raise ValueError("OCI_BUCKET must be set or bucket must be provided")
        raw_prefix = os.environ.get('OCI_OBJECT_PREFIX') if object_prefix is _UNSET else object_prefix
        self.object_prefix = raw_prefix or ''
        if self.object_prefix and not self.object_prefix.endswith('/'):
            # Without the slash the prefix runs into the key ('xbronze/...'), and a prefix 'a' would
            # also list what was written under 'ab'.
            raise ValueError(f"OCI_OBJECT_PREFIX must end with '/': {self.object_prefix!r}")

        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        config = {'region': signer.region, 'tenancy': signer.tenancy_id}
        self._client = oci.object_storage.ObjectStorageClient(config, signer=signer)
        # GetNamespace needs no policy, so it also confirms that authentication works.
        self.namespace = self._client.get_namespace().data

        logger.info(
            f"Initialized OCIStorageClient: region={signer.region}, bucket={self.bucket}, "
            f"object_prefix={self.object_prefix!r}"
        )

    def _object_name(self, key: str) -> str:
        return f"{self.object_prefix}{key}"

    def list_objects(self, prefix: str) -> List[str]:
        """주어진 prefix 의 모든 객체 키를 반환한다(페이지를 끝까지 읽음, OCI_OBJECT_PREFIX 는 뗌)."""
        keys: List[str] = []
        start = None
        while True:
            response = self._client.list_objects(
                self.namespace,
                self.bucket,
                prefix=self._object_name(prefix),
                start=start,
                limit=LIST_PAGE_SIZE,
            )
            keys.extend(obj.name.removeprefix(self.object_prefix) for obj in response.data.objects)
            start = response.data.next_start_with
            if not start:
                break
        logger.info(f"Listed {len(keys)} objects under '{prefix}'")
        return keys

    def get_parquet(self, key: str) -> pa.Table:
        """객체 저장소에서 Parquet 파일을 읽어 PyArrow Table 로 반환한다."""
        response = self._client.get_object(self.namespace, self.bucket, self._object_name(key))
        table = pq.read_table(io.BytesIO(response.data.content))
        logger.info(f"Read {table.num_rows} rows from '{key}'")
        return table

    def delete_object(self, key: str) -> None:
        """객체를 삭제한다. 없는 객체는 404 `oci.exceptions.ServiceError` 로 실패한다."""
        self._client.delete_object(self.namespace, self.bucket, self._object_name(key))
        logger.info(f"Deleted object '{key}'")

    def put_parquet(self, key: str, table: pa.Table) -> None:
        """PyArrow Table 을 Snappy 압축 Parquet 으로 업로드한다(덮어쓰기).

        버전 관리가 켜진 버킷에서는 덮어쓴 이전 판이 남는다.
        """
        buf = io.BytesIO()
        pq.write_table(table, buf, compression='snappy')
        # The whole file as bytes: every retry the SDK makes sends the same body, so the overwrite
        # stays idempotent.
        self._client.put_object(self.namespace, self.bucket, self._object_name(key), buf.getvalue())
        logger.info(f"Uploaded {table.num_rows} rows to '{key}'")
