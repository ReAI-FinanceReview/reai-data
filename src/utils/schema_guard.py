"""DB 스키마가 코드가 기대하는 Alembic 리비전에 이르렀는지 확인한다.

새 열을 쓰는 코드가 마이그레이션 전 DB 에서 돌면 ``column ... does not exist`` 같은 SQL 오류로
죽는다. 쓰기 전에 ``require_revision`` 을 부르면 그 대신 무엇을 해야 하는지 말하는 오류로 멈춘다.
"""

from __future__ import annotations

from pathlib import Path

from alembic.script import ScriptDirectory
from alembic.util import CommandError
from sqlalchemy import text

_ALEMBIC_DIR = Path(__file__).resolve().parents[2] / 'alembic'
UPGRADE_COMMAND = 'PYTHONPATH=. uv run alembic upgrade head'
# 마이그레이션 절차 문서. 리비전에 따로 런북(사전 점검, 순서)이 있으면 호출부가 runbook 으로 넘긴다.
DEFAULT_RUNBOOK = 'docs/schema-management.md'


class SchemaRevisionError(RuntimeError):
    """DB 가 요구 리비전보다 뒤처졌거나 리비전을 알 수 없다."""


def require_revision(session, rev: str, runbook: str = DEFAULT_RUNBOOK) -> None:
    """DB 가 ``rev`` 이거나 그 후손 리비전에 있지 않으면 ``SchemaRevisionError`` 를 낸다.

    ``alembic_version`` 은 ``session`` 의 연결로 읽으므로 호출부의 트랜잭션 안에서 본 값이다.
    리비전 계보는 이 체크아웃의 ``alembic/versions`` 에서 읽는다. DB 의 리비전을 체크아웃이
    모르면(코드보다 DB 가 새것이거나 다른 갈래) 후손인지 알 수 없으므로 역시 멈춘다.
    """
    script = ScriptDirectory(str(_ALEMBIC_DIR))
    script.get_revision(rev)  # 요구 리비전 자체가 없으면 호출부 버그다. CommandError 그대로 둔다.

    # 표가 없을 때 SELECT 가 실패하면 호출부 트랜잭션이 중단되므로 먼저 있는지 본다.
    if session.execute(text("SELECT to_regclass('alembic_version')")).scalar() is None:
        current: list[str] = []
    else:
        current = list(session.execute(text('SELECT version_num FROM alembic_version')).scalars())

    if not current:
        raise SchemaRevisionError(
            f'database has no Alembic revision; revision {rev} is required. '
            f'Run `{UPGRADE_COMMAND}` (see {runbook}).'
        )
    for head in current:
        try:
            lineage = {script_.revision for script_ in script.walk_revisions(base='base', head=head)}
        except CommandError:
            raise SchemaRevisionError(
                f'database revision {head} is unknown to this checkout; revision {rev} or a '
                f'descendant is required. Deploy the code that matches the database, or run '
                f'`{UPGRADE_COMMAND}` from a checkout that knows {head} (see {runbook}).'
            ) from None
        if rev in lineage:
            return
    raise SchemaRevisionError(
        f'database is at revision {", ".join(current)}; revision {rev} or a descendant is '
        f'required. Run `{UPGRADE_COMMAND}` (see {runbook}).'
    )
