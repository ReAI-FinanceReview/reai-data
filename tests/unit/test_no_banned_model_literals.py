"""No string constant in src/, scripts/ or dags/ names a banned model family (#54, S0)

The ban list is ``llm.banned_model_prefixes`` in config/crawler_config.yml, the same list
``src/gold/llm_roles.py`` applies to the resolved model at run time, and the check is the same
``banned_prefix`` (so ``openai/<banned>`` and ``ft:<banned>:...`` ids are caught here too). This guard
catches the other way a banned model comes back: a literal in code (the summary model used to be one
in ``src/gold/action_analyzer.py``). The prefixes are read from the YAML, so this file holds none of
them and cannot match itself.
"""

import ast
from pathlib import Path

from src.gold.llm_roles import banned_prefix, load_llm_config

ROOT = Path(__file__).resolve().parents[2]
SCANNED_DIRS = ("src", "scripts", "dags")


def _banned_prefixes() -> list[str]:
    prefixes = load_llm_config(str(ROOT / "config" / "crawler_config.yml"))["banned_model_prefixes"]
    assert prefixes, "llm.banned_model_prefixes is empty; this guard would pass vacuously"
    return prefixes


def _banned_literals(source: str, filename: str, prefixes: list[str]) -> list[str]:
    hits = []
    for node in ast.walk(ast.parse(source, filename=filename)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if banned_prefix(node.value, prefixes) is not None:
                hits.append(f"{filename}:{node.lineno}: {node.value!r}")
    return hits


def test_the_scan_flags_a_banned_literal():
    """Without this, a scan that never matches would keep the guard below green."""
    prefixes = _banned_prefixes()
    plain = f"{prefixes[0]}o-mini"
    routed = f"openai/{prefixes[0]}o-mini"
    fine_tuned = f"ft:{prefixes[0]}o-mini:org::id"
    source = (
        "class Analyzer:\n"
        f'    MODEL = "{plain}"\n'
        f'    ROUTED = "{routed}"\n'
        f'    TUNED = "{fine_tuned}"\n'
        '    EMBEDDING = "text-embedding-3-small"\n'
    )

    assert _banned_literals(source, "planted.py", prefixes) == [
        f"planted.py:2: {plain!r}",
        f"planted.py:3: {routed!r}",
        f"planted.py:4: {fine_tuned!r}",
    ]


def test_no_string_constant_in_src_scripts_or_dags_starts_with_a_banned_prefix():
    prefixes = _banned_prefixes()
    hits = []
    for folder in SCANNED_DIRS:
        files = sorted((ROOT / folder).rglob("*.py"))
        assert files, f"no source files found under {folder}/"
        for path in files:
            hits += _banned_literals(
                path.read_text(encoding="utf-8"), path.relative_to(ROOT).as_posix(), prefixes
            )

    assert not hits, (
        "banned model literals (choose the model in llm.roles instead): " + "; ".join(hits)
    )
