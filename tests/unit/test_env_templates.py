"""The environment templates list every variable the code reads (issue #176).

`.env.example` is the full list: every variable that Python code under src/, scripts/,
dags/, alembic/ and tests/ reads, and every `${VAR}` in the Compose files, appears there,
most of them commented out. `.env.local.example` is the minimal set for a local run and
uses only names from the full list. A read through a constant (a module or class
attribute, or a module-level dict) counts as a read of the constant's value; a read whose
name the scan cannot resolve fails until its call site is listed in DYNAMIC_READS.
Shell scripts are not scanned; they only read tooling variables such as NODE.
"""
import ast
import re
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
SCANNED_DIRS = ("src", "scripts", "dags", "alembic", "tests")
COMPOSE_FILES = ("docker-compose.yml", "docker-compose.test.yml")
FULL_TEMPLATE = ".env.example"
LOCAL_TEMPLATE = ".env.local.example"

# Read by code but deliberately left out of the templates.
NOT_IN_TEMPLATE = {
    "APP_ENV": "read only by src/utils/path_resolver.py, which no pipeline code imports",
    "PARQUET_BASE_PATH": "read only by src/utils/path_resolver.py, which no pipeline code imports",
    "NO_PROXY": "tests add 127.0.0.1 to the process value so local servers bypass a proxy",
    "TZ": "tests switch the process time zone to check date handling",
}
# In a template but read by a library, not by this repository's code.
READ_BY_LIBRARY = {
    "JAVA_HOME": "JPype, which konlpy's Okt uses, finds the JVM through it",
}
# "path:line" of a read whose name is computed at run time -> the names it can take.
DYNAMIC_READS: dict[str, tuple[str, ...]] = {}

ENV_CALLS = {
    "os.getenv", "getenv", "os.environ.get", "environ.get", "os.environ.setdefault", "os.environ.pop",
}
ENVIRON = {"os.environ", "environ"}
TEMPLATE_LINE = re.compile(r"^\s*#?\s*([A-Z][A-Z0-9_]*)=")
COMPOSE_VAR = re.compile(r"\$\{([A-Z_][A-Z0-9_]*)")


def _dotted(node):
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _dotted(node.value)
        return f"{base}.{node.attr}" if base else None
    return None


def _string_constants(tree):
    """Module- and class-level `NAME = "..."` and `NAME = {...: "...", ...}` assignments."""
    found = {}
    bodies = [tree.body] + [node.body for node in ast.walk(tree) if isinstance(node, ast.ClassDef)]
    for body in bodies:
        for node in body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                target, value = node.targets[0].id, node.value
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
                target, value = node.target.id, node.value
            else:
                continue
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                found[target] = (value.value,)
            elif isinstance(value, ast.Dict) and value.values and all(
                isinstance(v, ast.Constant) and isinstance(v.value, str) for v in value.values
            ):
                found[target] = tuple(v.value for v in value.values)
    return found


def _names(arg, constants):
    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
        return (arg.value,)
    if isinstance(arg, ast.Name):
        return constants.get(arg.id)
    if isinstance(arg, ast.Attribute):
        return constants.get(arg.attr)
    if isinstance(arg, ast.Subscript):
        return _names(arg.value, constants) if isinstance(arg.value, (ast.Name, ast.Attribute)) else None
    return None


def scan_reads(root):
    """{name: ["path:line", ...]} of environment reads, and the call sites it could not resolve."""
    reads, unresolved = {}, []
    for sub in SCANNED_DIRS:
        if not (root / sub).is_dir():
            continue
        for path in sorted((root / sub).rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            constants = _string_constants(tree)
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and _dotted(node.func) in ENV_CALLS and node.args:
                    arg = node.args[0]
                elif isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Load) and _dotted(node.value) in ENVIRON:
                    arg = node.slice
                else:
                    continue
                where = f"{path.relative_to(root).as_posix()}:{node.lineno}"
                names = _names(arg, constants) or DYNAMIC_READS.get(where)
                if names is None:
                    unresolved.append(where)
                    continue
                for name in names:
                    reads.setdefault(name, []).append(where)
    return reads, unresolved


def compose_vars(root):
    found = {}
    for name in COMPOSE_FILES:
        for match in COMPOSE_VAR.finditer((root / name).read_text(encoding="utf-8")):
            found.setdefault(match.group(1), []).append(name)
    return found


def template_names(path):
    return {m.group(1) for line in path.read_text(encoding="utf-8").splitlines() if (m := TEMPLATE_LINE.match(line))}


@pytest.fixture(scope="module")
def code_reads():
    return scan_reads(ROOT)


def test_every_env_read_names_a_variable_the_scan_can_resolve(code_reads):
    _, unresolved = code_reads
    assert not unresolved, (
        "these reads compute the variable name at run time; read it through a string constant, "
        f"or list the call site with its possible names in DYNAMIC_READS: {unresolved}"
    )


def test_every_variable_the_code_or_compose_reads_is_in_the_full_template(code_reads):
    reads, _ = code_reads
    compose = compose_vars(ROOT)
    missing = sorted((reads.keys() | compose.keys()) - template_names(ROOT / FULL_TEMPLATE) - NOT_IN_TEMPLATE.keys())
    assert not missing, {name: reads.get(name) or compose.get(name) for name in missing}


def test_every_template_variable_is_read_somewhere(code_reads):
    reads, _ = code_reads
    documented = template_names(ROOT / FULL_TEMPLATE) | template_names(ROOT / LOCAL_TEMPLATE)
    unread = sorted(documented - reads.keys() - compose_vars(ROOT).keys() - READ_BY_LIBRARY.keys())
    assert not unread, f"nothing reads these template variables; remove them or say who reads them: {unread}"


def test_the_local_template_only_uses_names_from_the_full_template():
    extra = template_names(ROOT / LOCAL_TEMPLATE) - template_names(ROOT / FULL_TEMPLATE)
    assert not extra, sorted(extra)


def test_the_allow_lists_name_only_what_they_explain(code_reads):
    reads, _ = code_reads
    documented = template_names(ROOT / FULL_TEMPLATE)
    assert {name for name in NOT_IN_TEMPLATE if name not in reads or name in documented} == set()
    assert {name for name in READ_BY_LIBRARY if name in reads or name not in documented} == set()


def test_the_scan_resolves_literals_constants_class_attributes_and_dicts(tmp_path):
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "sample.py").write_text(
        "import os\n"
        "from os import environ, getenv\n"
        'MODULE_NAME = "FROM_MODULE"\n'
        'ROLE_ENV = {"a": "FROM_DICT_A", "b": "FROM_DICT_B"}\n'
        "class Reader:\n"
        '    NAME_ENV = "FROM_CLASS"\n'
        "    def read(self):\n"
        "        return os.getenv(self.NAME_ENV)\n"
        'os.getenv("FROM_LITERAL")\n'
        "os.environ.get(MODULE_NAME)\n"
        'environ["FROM_SUBSCRIPT"]\n'
        'getenv(ROLE_ENV["a"])\n'
        'os.environ["ONLY_WRITTEN"] = "1"\n'
        "os.getenv(compute())\n",
        encoding="utf-8",
    )

    reads, unresolved = scan_reads(tmp_path)

    assert set(reads) == {
        "FROM_LITERAL", "FROM_MODULE", "FROM_CLASS", "FROM_SUBSCRIPT", "FROM_DICT_A", "FROM_DICT_B",
    }
    assert unresolved == ["src/sample.py:14"]


def test_template_names_count_commented_entries_but_not_prose(tmp_path):
    template = tmp_path / ".env.example"
    template.write_text(
        "SET_VALUE=1\n"
        "# OPTIONAL_VALUE=\n"
        "#   INDENTED_OPTIONAL=x\n"
        "# - prose that mentions MINIO_ENDPOINT=host:9000 inline\n"
        "lowercase=1\n",
        encoding="utf-8",
    )

    assert template_names(template) == {"SET_VALUE", "OPTIONAL_VALUE", "INDENTED_OPTIONAL"}
