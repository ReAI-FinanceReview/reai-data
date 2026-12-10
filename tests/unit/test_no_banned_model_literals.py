"""No string constant in src/ names a banned model family (#54, S0)

The ban list is ``llm.banned_model_prefixes`` in config/crawler_config.yml, the same list
``src/gold/llm_roles.py`` applies to the resolved model at run time. This guard catches the other
way a banned model comes back: a literal in code (the summary model used to be one in
``src/gold/action_analyzer.py``). The prefixes are read from the YAML, so this file holds none of
them and cannot match itself.
"""

import ast
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def _banned_prefixes() -> list[str]:
    config = yaml.safe_load((ROOT / "config" / "crawler_config.yml").read_text(encoding="utf-8"))
    prefixes = [str(p).lower() for p in config["llm"]["banned_model_prefixes"]]
    assert prefixes, "llm.banned_model_prefixes is empty; this guard would pass vacuously"
    return prefixes


def _banned_literals(source: str, filename: str, prefixes: list[str]) -> list[str]:
    hits = []
    for node in ast.walk(ast.parse(source, filename=filename)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if any(node.value.lower().startswith(p) for p in prefixes):
                hits.append(f"{filename}:{node.lineno}: {node.value!r}")
    return hits


def test_the_scan_flags_a_banned_literal():
    """Without this, a scan that never matches would keep the guard below green."""
    prefixes = _banned_prefixes()
    source = f'class Analyzer:\n    MODEL = "{prefixes[0]}o-mini"\n'

    assert _banned_literals(source, "planted.py", prefixes) == [
        f"planted.py:2: '{prefixes[0]}o-mini'"
    ]


def test_no_string_constant_in_src_starts_with_a_banned_prefix():
    prefixes = _banned_prefixes()
    files = sorted((ROOT / "src").rglob("*.py"))
    assert files, "no source files found under src/"

    hits = []
    for path in files:
        hits += _banned_literals(
            path.read_text(encoding="utf-8"), path.relative_to(ROOT).as_posix(), prefixes
        )

    assert not hits, (
        "banned model literals in src/ (choose the model in llm.roles instead): " + "; ".join(hits)
    )
