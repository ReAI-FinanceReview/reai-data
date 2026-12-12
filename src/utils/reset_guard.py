"""스키마를 지우기 전에 접속한 서버가 지워도 되는 reai 스택인지 서버 자체로 확인한다 (#113).

``scripts/bootstrap_db.py`` 와 시험 fixture 는 ``DROP SCHEMA public CASCADE`` 로 시작한다. 포트나
URL 검사는 설정값끼리 비교할 뿐이라, 실제로 어느 서버가 받았는지는 보지 못한다. 그래서
compose 파일이 PostgreSQL 을 ``cluster_name`` 표지와 함께 띄우고, 스키마를 지우는 코드는 같은
연결에서 먼저 ``SHOW cluster_name`` 을 읽어 허용 목록과 대조한다. ``cluster_name`` 은 서버를 시작할
때만 정할 수 있어(``postmaster`` 문맥) 세션이 바꿀 수 없고, 어느 역할이든 읽을 수 있다. 같은
호스트의 운영 PostgreSQL 은 다른 이름을 쓰므로 목록에 없어 거부된다.
"""

from __future__ import annotations

# docker-compose.yml 의 개발 스택. 개발 데이터가 들어 있어 bootstrap 만 지울 수 있다.
DEV_CLUSTER_NAME = "reai-dev"
# docker-compose.test.yml, CI 의 서비스 컨테이너, 시험용으로 직접 띄운 컨테이너.
TEST_CLUSTER_NAME = "reai-test"

# bootstrap 은 개발 스택을 다시 만들거나 시험 DB 를 준비한다.
BOOTSTRAP_CLUSTER_NAMES = frozenset({DEV_CLUSTER_NAME, TEST_CLUSTER_NAME})
# 시험 세션은 실행할 때마다 public 을 지우므로 개발 스택의 데이터에는 닿지 않게 한다.
TEST_CLUSTER_NAMES = frozenset({TEST_CLUSTER_NAME})

RECREATE_DOC = 'docs/local-development.md, "Database reset marker"'


class ResetTargetError(RuntimeError):
    """접속한 서버의 ``cluster_name`` 이 허용 목록에 없다."""


def require_reset_target(cursor, allowed: frozenset[str], target: str) -> None:
    """``cursor`` 가 붙은 서버의 ``cluster_name`` 이 ``allowed`` 에 없으면 ``ResetTargetError``.

    ``cursor`` 는 곧 ``DROP SCHEMA`` 를 실행할 DBAPI 커서다. 같은 연결에서 읽어야 확인한 서버와
    지우는 서버가 같다. ``target`` 은 메시지에 쓰는 대상 설명이다(비밀번호를 가린 URL).
    """
    cursor.execute("SHOW cluster_name")
    (cluster_name,) = cursor.fetchone()
    if cluster_name not in allowed:
        raise ResetTargetError(
            f"Refusing to drop the public schema of {target}: its cluster_name is "
            f"{cluster_name!r}, not one of {sorted(allowed)}. Only a disposable reai stack "
            f"carries such a name: docker-compose.yml starts PostgreSQL with "
            f"cluster_name={DEV_CLUSTER_NAME} and docker-compose.test.yml with "
            f"cluster_name={TEST_CLUSTER_NAME}. A container created before #113 has none; "
            f"recreate it ({RECREATE_DOC})."
        )
