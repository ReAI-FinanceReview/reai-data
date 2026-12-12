"""Every environment variable the repository reads is documented (issue #176).

A variable is documented in one of three places, by who gives it a value:

- `.env.example`: what production code reads. That is Python outside tests/, the Compose files
  other than the test one, and `${VAR}` placeholders in config/*.yml. Most entries are commented
  out with their default.
- the "Test environment variables" table in tests/AGENTS.md: what only tests/ and the test
  Compose file read. Those stay out of `.env.example`, which is copied to `.env`, because Compose
  and some test modules load `.env`.
- NOT_IN_TEMPLATE below: production reads given only in the shell, or only by a module nothing
  imports, each with its reason.

`.env.local.example` is the minimal set for a local run and uses only names from `.env.example`.

The scan resolves a variable name given as a string literal, a module constant, a class
constant read through self, cls or the class name, a local assigned once in the same function,
or a key of a module or class dict of strings (`D[key]`, `D.get(key)`). It follows `import os as
x` and `from os import environ, getenv`. Writes to the environment and handing the whole of it
to a call (`patch.dict(os.environ, ...)`, `{**os.environ}`) are not reads. Any other read whose
name it cannot resolve fails until its function is listed in DYNAMIC_READS. Shell scripts and
workflow YAML are not scanned.
"""
import ast
import fnmatch
import os
import re
from collections import Counter
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
FULL_TEMPLATE = ".env.example"
LOCAL_TEMPLATE = ".env.local.example"
TESTS_DOC = "tests/AGENTS.md"
TESTS_DOC_SECTION = "### Test environment variables"
SKIPPED_DIRS = {"node_modules", "__pycache__"}  # also hidden ones (.venv, .git) and any holding pyvenv.cfg
COMPOSE_FILES = ("docker-compose*.yml", "docker-compose*.yaml", "compose*.yml", "compose*.yaml")
CONFIG_DIR = "config"

# Production reads deliberately left out of `.env.example`.
NOT_IN_TEMPLATE = {
    "APP_ENV": "read only by src/utils/path_resolver.py, which no pipeline code imports",
    "PARQUET_BASE_PATH": "read only by src/utils/path_resolver.py and its config/paths.yml placeholders; "
    "no pipeline code imports that module",
    "REAI_LIVE_LLM": "the per-run switch for paid calls in scripts/llm_smoke.py, given in the shell; "
    "the script refuses to run when .env sets it",
}
# In `.env.example` but read by a library, not by this repository's code.
READ_BY_LIBRARY = {
    "JAVA_HOME": "JPype, which konlpy's Okt uses, finds the JVM through it",
}
# "path::function" holding a read whose name is computed at run time -> the names it can take.
DYNAMIC_READS: dict[str, tuple[str, ...]] = {
    # Copies every DATA_* and PATH_* variable for config placeholders; the placeholder scan sees
    # the ones config/*.yml uses.
    "src/utils/path_resolver.py::PathResolver._load_env_vars": (),
    # Hands the environment, minus PYTEST_* variables, to a child pytest run.
    "tests/unit/test_unit_service_guard.py::_run_pytest": (),
}

READ_CALLS = {"os.getenv", "os.environ.get", "os.environ.setdefault", "os.environ.pop"}
ENVIRON_WRITES = {"update", "clear"}
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)
COMPREHENSIONS = (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)
SCOPES = FUNCTIONS + COMPREHENSIONS + (ast.Lambda, ast.ClassDef)
TEMPLATE_LINE = re.compile(r"^\s*#?\s*([A-Z][A-Z0-9_]*)=")
TESTS_DOC_ROW = re.compile(r"^\|\s*([A-Z][A-Z0-9_]*)\s*\|")  # no backticks: AGENTS.md checks those as file names
COMPOSE_VAR = re.compile(r"(?<!\$)\$(?:\{([A-Z_][A-Z0-9_]*)|([A-Z_][A-Z0-9_]*))")
CONFIG_VAR = re.compile(r"\$\{([A-Z_][A-Z0-9_]*)")


def _walk_files(root, patterns):
    for folder, dirs, files in os.walk(root):
        dirs[:] = sorted(
            d for d in dirs
            if not d.startswith(".") and d not in SKIPPED_DIRS and not (Path(folder) / d / "pyvenv.cfg").exists()
        )
        for name in sorted(files):
            if any(fnmatch.fnmatch(name, pattern) for pattern in patterns):
                yield Path(folder) / name


def _bound_names(target):
    return [node.id for node in ast.walk(target) if isinstance(node, ast.Name)]


def _bindings(scope):
    """name -> values bound directly in `scope`; None stands for a binding the scan cannot follow."""
    found = {}

    def bind(name, value=None):
        found.setdefault(name, []).append(value)

    if isinstance(scope, COMPREHENSIONS):
        for generator in scope.generators:
            for name in _bound_names(generator.target):
                bind(name)
        return found
    if isinstance(scope, FUNCTIONS + (ast.Lambda,)):
        args = scope.args
        for arg in args.posonlyargs + args.args + args.kwonlyargs + [args.vararg, args.kwarg]:
            if arg is not None:
                bind(arg.arg)
    stack = [scope.body] if isinstance(scope, ast.Lambda) else list(scope.body)
    while stack:
        node = stack.pop()
        if isinstance(node, ast.Assign):
            for target in node.targets:
                for name in _bound_names(target):
                    bind(name, node.value if isinstance(target, ast.Name) else None)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            bind(node.target.id, node.value)
        elif isinstance(node, (ast.AugAssign, ast.For, ast.AsyncFor, ast.NamedExpr)):
            for name in _bound_names(node.target):
                bind(name)
        elif isinstance(node, ast.withitem) and node.optional_vars is not None:
            for name in _bound_names(node.optional_vars):
                bind(name)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bind((alias.asname or alias.name).split(".")[0])
        elif isinstance(node, FUNCTIONS + (ast.ClassDef,)):
            bind(node.name)
            continue  # its body is its own scope
        if not isinstance(node, COMPREHENSIONS + (ast.Lambda,)):
            stack.extend(ast.iter_child_nodes(node))
    return found


class _Module:
    """Environment reads in one parsed file, with the names each read can take."""

    def __init__(self, tree):
        self.tree = tree
        self.parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
        self.classes = {node.name: node for node in tree.body if isinstance(node, ast.ClassDef)}
        targets = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "os" or alias.name.startswith("os."):
                        targets.setdefault(alias.asname or "os", set()).add("os")
            elif isinstance(node, ast.ImportFrom) and node.module == "os":
                for alias in node.names:
                    targets.setdefault(alias.asname or alias.name, set()).add(f"os.{alias.name}")
        # A name imported from os as two different things (in different scopes) is not followed;
        # every use of it is reported instead.
        self.aliases = {name: next(iter(found)) for name, found in targets.items() if len(found) == 1}
        self.ambiguous = {name for name, found in targets.items() if len(found) > 1}
        self._bindings = {}

    def canonical(self, node):
        """`os.environ.get` for `environ.get` after `from os import environ`; None outside os."""
        parts = []
        while isinstance(node, ast.Attribute):
            parts.append(node.attr)
            node = node.value
        if not isinstance(node, ast.Name) or node.id not in self.aliases:
            return None
        return ".".join([self.aliases[node.id], *reversed(parts)])

    def scopes(self, node):
        """Enclosing scopes from the innermost out, ending with the module."""
        while node in self.parents:
            node = self.parents[node]
            if isinstance(node, SCOPES):
                yield node
        yield self.tree

    def qualname(self, node):
        names = [scope.name for scope in self.scopes(node) if isinstance(scope, FUNCTIONS + (ast.ClassDef,))]
        return ".".join(reversed(names)) or "<module>"

    def bindings(self, scope):
        if scope not in self._bindings:
            self._bindings[scope] = _bindings(scope)
        return self._bindings[scope]

    def binding(self, name, at):
        """(scope, values) of the binding of `name` that a read at `at` sees; (None, []) if none."""
        for index, scope in enumerate(self.scopes(at)):
            if isinstance(scope, ast.ClassDef) and index > 0:
                continue  # a class body is not visible from the functions inside it
            if name in self.bindings(scope):
                return scope, self.bindings(scope)[name]
        return None, []

    def owner(self, node, at):
        """The class `node` names: self or cls inside a method, or a module-level class."""
        if not isinstance(node, ast.Name):
            return None
        if node.id in ("self", "cls"):
            scopes = list(self.scopes(at))
            for inner, outer in zip(scopes, scopes[1:]):
                if isinstance(inner, FUNCTIONS) and isinstance(outer, ast.ClassDef):
                    return outer
            return None
        scope, values = self.binding(node.id, at)
        return self.classes.get(node.id) if scope is self.tree and len(values) == 1 else None

    def target(self, node, at):
        """The one value a Name or a class attribute is bound to, or None."""
        if isinstance(node, ast.Name):
            values = self.binding(node.id, at)[1]
        elif isinstance(node, ast.Attribute) and (owner := self.owner(node.value, at)) is not None:
            values = self.bindings(owner).get(node.attr, [])
        else:
            return None
        return values[0] if len(values) == 1 else None

    def dict_values(self, node, at, depth):
        value = self.target(node, at)
        if not isinstance(value, ast.Dict) or not value.values or None in value.keys:
            return None
        names = [self.strings(item, item, depth + 1) for item in value.values]
        return None if None in names else tuple(name for group in names for name in group)

    def strings(self, node, at, depth=0):
        """The variable names `node` can evaluate to, or None when the scan cannot tell."""
        if depth > 10:
            return None
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return (node.value,)
        if isinstance(node, (ast.Name, ast.Attribute)):
            value = self.target(node, at)
            return None if value is None else self.strings(value, value, depth + 1)
        if isinstance(node, ast.Subscript):
            return self.dict_values(node.value, at, depth)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "get":
            names = self.dict_values(node.func.value, at, depth)
            if names is None or len(node.args) < 2 or (
                isinstance(node.args[1], ast.Constant) and node.args[1].value is None
            ):
                return names
            default = self.strings(node.args[1], at, depth + 1)
            return None if default is None else names + default
        return None

    def env_reads(self):
        """(node, name expression or None) for every read of the process environment, by line."""
        found = []
        for node in ast.walk(self.tree):
            if isinstance(node, ast.Call) and self.canonical(node.func) in READ_CALLS:
                keyed = [kw.value for kw in node.keywords if kw.arg == "key"]
                found.append((node, (node.args[:1] or keyed or [None])[0]))
            elif isinstance(node, (ast.Name, ast.Attribute)) and self.canonical(node) == "os.environ":
                use = self.environ_use(node)
                if use is not None:
                    found.append((node, use[0]))
            elif isinstance(node, (ast.Name, ast.Attribute)) and self.canonical(node) == "os.getenv":
                call = self.parents.get(node)
                if not (isinstance(call, ast.Call) and call.func is node):
                    found.append((node, None))  # getenv handed on, e.g. get = os.getenv
            elif isinstance(node, ast.Name) and node.id in self.ambiguous and isinstance(node.ctx, ast.Load):
                found.append((node, None))
        return sorted(found, key=lambda item: (item[0].lineno, item[0].col_offset))

    def environ_use(self, node):
        """(name expression or None,) when `node` reads the environment, None when it does not."""
        parent = self.parents.get(node)
        if isinstance(parent, ast.Attribute):
            call = self.parents.get(parent)
            if isinstance(call, ast.Call) and call.func is parent and (
                self.canonical(parent) in READ_CALLS or parent.attr in ENVIRON_WRITES
            ):
                return None  # a read call is handled as a call; update and clear write
            return (None,)  # items(), keys(), copy() and the like
        if isinstance(parent, ast.Subscript) and parent.value is node:
            return (parent.slice,) if isinstance(parent.ctx, ast.Load) else None
        if (
            isinstance(parent, ast.Compare)
            and parent.comparators == [node]
            and isinstance(parent.ops[0], (ast.In, ast.NotIn))
        ):
            return (parent.left,)
        if isinstance(parent, ast.Call) and (node in parent.args or any(kw.value is node for kw in parent.keywords)):
            return None
        if isinstance(parent, ast.Dict) and any(
            key is None and value is node for key, value in zip(parent.keys, parent.values)
        ):
            return None
        return (None,)


def scan_reads(root, dynamic=None):
    """({name: ["path:line", ...]}, unresolved "path:line in function" sites, DYNAMIC_READS keys used)."""
    dynamic = DYNAMIC_READS if dynamic is None else dynamic
    reads, unresolved, used = {}, [], set()
    for path in _walk_files(root, ("*.py",)):
        rel = path.relative_to(root).as_posix()
        module = _Module(ast.parse(path.read_text(encoding="utf-8")))
        for node, expression in module.env_reads():
            where = f"{rel}:{node.lineno}"
            names = None if expression is None else module.strings(expression, node)
            if names is None:
                key = f"{rel}::{module.qualname(node)}"
                if key not in dynamic:
                    unresolved.append(f"{where} in {module.qualname(node)}")
                    continue
                used.add(key)
                names = dynamic[key]
            for name in names:
                reads.setdefault(name, []).append(where)
    return reads, unresolved, used


def placeholder_reads(root):
    """{name: ["path:line", ...]} of the variables Compose files and config/*.yml substitute."""
    sources = [(path, COMPOSE_VAR) for path in _walk_files(root, COMPOSE_FILES)]
    if (root / CONFIG_DIR).is_dir():
        sources += [(path, CONFIG_VAR) for path in _walk_files(root / CONFIG_DIR, ("*.yml", "*.yaml"))]
    found = {}
    for path, pattern in sources:
        rel = path.relative_to(root).as_posix()
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if line.lstrip().startswith("#"):
                continue
            for match in pattern.finditer(line):
                found.setdefault(next(group for group in match.groups() if group), []).append(f"{rel}:{number}")
    return found


def is_test_source(site):
    rel = site.rsplit(":", 1)[0]
    return rel.startswith("tests/") or ".test." in rel.rsplit("/", 1)[-1]


def template_entries(path):
    return [m.group(1) for line in path.read_text(encoding="utf-8").splitlines() if (m := TEMPLATE_LINE.match(line))]


def documented_test_variables(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    assert TESTS_DOC_SECTION in lines, f"{path} has no '{TESTS_DOC_SECTION}' section"
    names = []
    for line in lines[lines.index(TESTS_DOC_SECTION) + 1:]:
        if line.startswith("#"):
            break
        if m := TESTS_DOC_ROW.match(line):
            names.append(m.group(1))
    return names


@pytest.fixture(scope="module")
def scan():
    reads, unresolved, used = scan_reads(ROOT)
    for name, sites in placeholder_reads(ROOT).items():
        reads.setdefault(name, []).extend(sites)
    production = {name for name, sites in reads.items() if not all(map(is_test_source, sites))}
    return {
        "reads": reads,
        "unresolved": unresolved,
        "used": used,
        "production": production,
        "test_only": reads.keys() - production,
        "template": set(template_entries(ROOT / FULL_TEMPLATE)),
        "tests_doc": set(documented_test_variables(ROOT / TESTS_DOC)),
    }


def test_every_env_read_names_a_variable_the_scan_can_resolve(scan):
    assert not scan["unresolved"], (
        "these reads compute the variable name at run time; read it through a string constant, "
        f"or list 'path::function' with its possible names in DYNAMIC_READS: {scan['unresolved']}"
    )


def test_every_dynamic_read_entry_still_matches_a_computed_read(scan):
    stale = sorted(DYNAMIC_READS.keys() - scan["used"])
    assert not stale, f"no computed read is left in these DYNAMIC_READS functions; remove them: {stale}"


def test_every_variable_production_code_reads_is_in_the_full_template(scan):
    missing = sorted(scan["production"] - scan["template"] - NOT_IN_TEMPLATE.keys())
    assert not missing, {name: scan["reads"][name] for name in missing}


def test_every_variable_only_tests_read_is_in_the_tests_doc(scan):
    missing = sorted(scan["test_only"] - scan["tests_doc"])
    assert not missing, {name: scan["reads"][name] for name in missing}


def test_every_full_template_variable_is_read_by_production_code(scan):
    unread = sorted(scan["template"] - scan["production"] - READ_BY_LIBRARY.keys())
    assert not unread, (
        "no production code reads these .env.example variables; remove them, or move a variable "
        f"only tests read to the table in {TESTS_DOC}: {unread}"
    )


def test_every_tests_doc_variable_is_read_only_by_tests(scan):
    wrong = {name: scan["reads"].get(name) for name in sorted(scan["tests_doc"] - scan["test_only"])}
    assert not wrong, (
        f"no test reads these {TESTS_DOC} variables, or production code reads them too "
        f"(then they belong in .env.example): {wrong}"
    )


def test_the_local_template_only_uses_names_from_the_full_template():
    extra = set(template_entries(ROOT / LOCAL_TEMPLATE)) - set(template_entries(ROOT / FULL_TEMPLATE))
    assert not extra, sorted(extra)


@pytest.mark.parametrize("path", [FULL_TEMPLATE, LOCAL_TEMPLATE, TESTS_DOC])
def test_each_variable_has_one_entry(path):
    entries = documented_test_variables(ROOT / path) if path == TESTS_DOC else template_entries(ROOT / path)
    twice = sorted(name for name, count in Counter(entries).items() if count > 1)
    assert not twice, f"{path} lists these more than once, so deleting one entry goes unnoticed: {twice}"


def test_not_in_template_holds_only_production_reads_left_out(scan):
    wrong = sorted(name for name in NOT_IN_TEMPLATE if name not in scan["production"] or name in scan["template"])
    assert not wrong, f"NOT_IN_TEMPLATE should hold only production reads missing from .env.example: {wrong}"


def test_read_by_library_holds_only_template_entries_no_code_reads(scan):
    wrong = sorted(name for name in READ_BY_LIBRARY if name in scan["reads"] or name not in scan["template"])
    assert not wrong, f"READ_BY_LIBRARY should hold only .env.example entries no code reads: {wrong}"


def _scan_source(tmp_path, source, dynamic=None):
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "sample.py").write_text(source, encoding="utf-8")
    return scan_reads(tmp_path, dynamic or {})


def test_the_scan_resolves_names_in_their_own_scope(tmp_path):
    reads, unresolved, _ = _scan_source(
        tmp_path,
        "import os as o\n"
        "from os import environ as env, getenv\n"
        'MODULE_NAME = "FROM_MODULE"\n'
        'ANNOTATED: str = "FROM_ANNOTATED"\n'
        'ROLE_ENV = {"a": "FROM_DICT_A", "b": "FROM_DICT_B"}\n'
        "class First:\n"
        '    MODEL_ENV = "FROM_FIRST"\n'
        "    def read(self):\n"
        "        return o.getenv(self.MODEL_ENV)\n"
        "class Second:\n"
        '    MODEL_ENV = "FROM_SECOND"\n'
        '    ROLES = {"x": "FROM_CLASS_DICT"}\n'
        "    def read(self, role):\n"
        "        return o.getenv(self.MODEL_ENV), env.get(self.ROLES.get(role))\n"
        "def by_role(role):\n"
        "    env_name = ROLE_ENV.get(role)\n"
        "    return o.getenv(env_name) if env_name else None\n"
        'o.getenv("FROM_LITERAL")\n'
        "env.get(MODULE_NAME)\n"
        "getenv(ANNOTATED)\n"
        'env["FROM_SUBSCRIPT"]\n'
        'getenv(ROLE_ENV["a"])\n'
        "getenv(First.MODEL_ENV)\n"
        'getenv(key="FROM_KEYWORD")\n'
        '"FROM_MEMBERSHIP" in env\n'
        'env.setdefault("FROM_SETDEFAULT", "1")\n'
        'env.pop("FROM_POP", None)\n'
        'env["ONLY_WRITTEN"] = "1"\n'
        'del env["ONLY_DELETED"]\n'
        'env.update({"ONLY_UPDATED": "1"})\n'
        "copy = {**env}\n"
        "handed_on(env)\n",
    )

    assert unresolved == []
    assert set(reads) == {
        "FROM_MODULE", "FROM_ANNOTATED", "FROM_DICT_A", "FROM_DICT_B", "FROM_FIRST", "FROM_SECOND",
        "FROM_CLASS_DICT", "FROM_LITERAL", "FROM_SUBSCRIPT", "FROM_KEYWORD", "FROM_MEMBERSHIP",
        "FROM_SETDEFAULT", "FROM_POP",
    }
    assert reads["FROM_FIRST"] == ["src/sample.py:9", "src/sample.py:23"]
    assert reads["FROM_DICT_A"] == ["src/sample.py:17", "src/sample.py:22"]


def test_the_scan_reports_reads_it_cannot_resolve(tmp_path):
    _, unresolved, _ = _scan_source(
        tmp_path,
        "import os\n"
        "from os import environ as read\n"
        'KEY = "DATABASE_URL"\n'
        'TWICE = "A"\n'
        'TWICE = "B"\n'
        "def shadowed(KEY):\n"
        "    return os.getenv(KEY)\n"
        "def foreign(cfg):\n"
        "    return os.getenv(cfg.KEY)\n"
        "def other():\n"
        "    from os import getenv as read\n"
        "os.getenv(compute())\n"
        "os.getenv(TWICE)\n"
        "os.getenv()\n"
        "for name in os.environ:\n"
        "    pass\n"
        "items = os.environ.items()\n"
        "alias = os.environ\n"
        'values = [os.getenv(KEY) for KEY in ("SHADOWED_BY_THE_LOOP",)]\n'
        "get = os.getenv\n"
        'read.get("THROUGH_AN_AMBIGUOUS_ALIAS")\n',
    )

    assert unresolved == [
        "src/sample.py:7 in shadowed",
        "src/sample.py:9 in foreign",
        *(f"src/sample.py:{line} in <module>" for line in (12, 13, 14, 15, 17, 18, 19, 20, 21)),
    ]


def test_the_scan_skips_virtual_environments(tmp_path):
    (tmp_path / "env" / "lib").mkdir(parents=True)
    (tmp_path / "env" / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")
    (tmp_path / "env" / "lib" / "vendor.py").write_text('import os\nos.getenv("IN_A_VENV")\n', encoding="utf-8")

    reads, unresolved, _ = _scan_source(tmp_path, 'import os\nos.getenv("IN_SOURCE")\n')

    assert (set(reads), unresolved) == ({"IN_SOURCE"}, [])


def test_dynamic_reads_resolve_a_computed_read_by_its_function(tmp_path):
    source = "import os\nclass Holder:\n    def read(self, name):\n        return os.getenv(name)\n"
    dynamic = {"src/sample.py::Holder.read": ("FROM_TABLE",), "src/sample.py::gone": ("STALE",)}

    reads, unresolved, used = _scan_source(tmp_path, source, dynamic)

    assert (reads, unresolved, used) == ({"FROM_TABLE": ["src/sample.py:4"]}, [], {"src/sample.py::Holder.read"})


def test_placeholders_count_compose_and_config_substitutions(tmp_path):
    (tmp_path / "deploy").mkdir()
    (tmp_path / "deploy" / "docker-compose.prod.yml").write_text(
        "# ${IN_COMMENT}\n"
        'ports: ["${BRACED}:5432", "$UNBRACED", "${WITH_DEFAULT:-1}", "${OUTER:+${INNER}:}"]\n'
        "command: mc alias $$ESCAPED $${ESCAPED_BRACED}\n",
        encoding="utf-8",
    )
    (tmp_path / CONFIG_DIR).mkdir()
    (tmp_path / CONFIG_DIR / "paths.yml").write_text(
        '# Use ${IN_COMMENT_TOO}\nbase: "${FROM_CONFIG}/x"\npattern: "^$NOT_A_VARIABLE"\n', encoding="utf-8"
    )

    found = placeholder_reads(tmp_path)

    assert set(found) == {"BRACED", "UNBRACED", "WITH_DEFAULT", "OUTER", "INNER", "FROM_CONFIG"}
    assert found["FROM_CONFIG"] == ["config/paths.yml:2"]
    assert not is_test_source(found["BRACED"][0])
    assert is_test_source("docker-compose.test.yml:10") and is_test_source("tests/conftest.py:73")


def test_template_entries_count_commented_entries_but_not_prose(tmp_path):
    template = tmp_path / ".env.example"
    template.write_text(
        "SET_VALUE=1\n"
        "# OPTIONAL_VALUE=\n"
        "#   INDENTED_OPTIONAL=x\n"
        "# - prose that mentions MINIO_ENDPOINT=host:9000 inline\n"
        "lowercase=1\n"
        "SET_VALUE=2\n",
        encoding="utf-8",
    )

    assert template_entries(template) == ["SET_VALUE", "OPTIONAL_VALUE", "INDENTED_OPTIONAL", "SET_VALUE"]
