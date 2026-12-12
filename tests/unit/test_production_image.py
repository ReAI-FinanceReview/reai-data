"""The production image's pins and build context (issue #148).

These tests read `Dockerfile` and `.dockerignore` as text, so they need neither Docker nor a
network. Building the image and the checks inside it are in docs/production-image.md.
"""
import fnmatch
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = ROOT / "Dockerfile"
DOCKERIGNORE = ROOT / ".dockerignore"

# Never in the build context: secrets, git data, local environments, tests, docs, data and logs.
NEVER_IN_CONTEXT = (".env", ".git", ".venv", "tests", "docs", "data", "logs")
# Must win inside the re-included folders too, so they come after the last re-include.
EXCLUDED_EVERYWHERE = ("**/.env*", "**/*.pem", "**/*.key", "**/*credential*")
# Files the image runs or reads; an exclusion above that matched one would drop it silently.
RUNTIME_SUFFIXES = (".py", ".yml", ".yaml", ".ini")
UV_MOUNT = re.compile(r"--mount=from=uv,source=/uv,target=(\S+)")
ARG_LINE = re.compile(r"^ARG (\w+)=(\S+)$", re.MULTILINE)
ENV_LINE = re.compile(r"^ENV (\w+)=", re.MULTILINE)
FROM_LINE = re.compile(r"^FROM (\S+)", re.MULTILINE)
COPY_LINE = re.compile(r"^COPY (?!--from)(.+) \S+$", re.MULTILINE)
TEMPLATE_LINE = re.compile(r"^\s*#?\s*([A-Z][A-Z0-9_]*)=", re.MULTILINE)  # as in test_env_templates.py


def _ignore_patterns() -> list[str]:
    lines = (line.strip() for line in DOCKERIGNORE.read_text().splitlines())
    return [line for line in lines if line and not line.startswith("#")]


def _dockerfile_args() -> dict[str, str]:
    return dict(ARG_LINE.findall(DOCKERFILE.read_text()))


def _instructions() -> list[str]:
    """Dockerfile instructions with their continuation lines joined, comments left out."""
    joined, current = [], ""
    for line in DOCKERFILE.read_text().splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        current += " " + line.strip().removesuffix("\\")
        if not line.rstrip().endswith("\\"):
            joined.append(current.strip())
            current = ""
    return joined


def test_dockerignore_is_an_allowlist_of_what_the_dockerfile_copies():
    patterns = _ignore_patterns()
    reincluded = {p[1:].rstrip("/") for p in patterns if p.startswith("!")}
    copied = {
        source.rstrip("/")
        for sources in COPY_LINE.findall(DOCKERFILE.read_text())
        for source in sources.split()
    }

    assert patterns[0] == "*", "the context must start from nothing and re-include what it needs"
    assert reincluded == copied, "re-include exactly the paths the Dockerfile copies"


def test_dockerignore_keeps_secrets_and_local_state_out():
    patterns = _ignore_patterns()
    reincluded = [p[1:].rstrip("/") for p in patterns if p.startswith("!")]
    last_reinclude = max(i for i, p in enumerate(patterns) if p.startswith("!"))

    assert not set(NEVER_IN_CONTEXT) & set(reincluded)
    assert not [p for p in reincluded if p.startswith(".env")]
    for pattern in EXCLUDED_EVERYWHERE:
        assert pattern in patterns[last_reinclude + 1:], f"{pattern} must follow every re-include"


def test_base_and_uv_images_are_pinned_through_args():
    args = _dockerfile_args()
    froms = FROM_LINE.findall(DOCKERFILE.read_text())

    assert re.fullmatch(r"apache/airflow:\d+\.\d+\.\d+-python\d+\.\d+", args["AIRFLOW_IMAGE"])
    assert re.fullmatch(r"ghcr\.io/astral-sh/uv:\d+\.\d+\.\d+", args["UV_IMAGE"])
    assert froms == ["${UV_IMAGE}", "${AIRFLOW_IMAGE}"], "every image comes from a pinned ARG"


def _resolve(text: str, args: dict[str, str]) -> str:
    return re.sub(r"\$\{(\w+)\}", lambda m: args.get(m.group(1), m.group(0)), text)


def _uv_calls(run: str) -> list[str]:
    words = (w.strip('"') for w in run.split() if not w.startswith("--"))
    return [w for w in words if w in ("uv", "uvx") or w.endswith(("/uv", "/uvx"))]


def test_venv_is_built_by_the_pinned_uv_from_the_lock():
    """The base image has its own uv first on PATH, so the mounted one is called by its path."""
    args = _dockerfile_args()
    runs = [_resolve(i, args) for i in _instructions() if i.startswith("RUN ")]
    mounting = [r for r in runs if UV_MOUNT.search(r)]
    assert len(mounting) == 1, "exactly one RUN mounts the uv binary from the UV_IMAGE stage"
    run = mounting[0]
    target = UV_MOUNT.search(run).group(1)

    assert target.startswith("/"), f"the mount target must be an absolute path: {target}"
    assert _uv_calls(run) == [target], f"call uv only as {target}, the mount target"
    assert re.search(rf'"?{re.escape(target)}"? sync --locked ', run), (
        "sync with --locked so a stale lock fails the build"
    )
    others = {c for r in runs if r is not run for c in _uv_calls(r)}
    assert not others, f"no other RUN may call uv; it would be the base image's: {others}"


def test_exclusions_never_drop_a_file_the_image_runs():
    """The everywhere-exclusions match by name, so a module named like one would vanish."""
    globs = [p.removeprefix("**/") for p in EXCLUDED_EVERYWHERE]
    folders = [p[1:].rstrip("/") for p in _ignore_patterns() if p.startswith("!")]
    runtime = [
        f
        for folder in folders
        if (ROOT / folder).is_dir()
        for f in (ROOT / folder).rglob("*")
        if f.is_file() and "__pycache__" not in f.parts and f.suffix in RUNTIME_SUFFIXES
    ]
    dropped = [
        str(f.relative_to(ROOT))
        for f in runtime
        if any(fnmatch.fnmatchcase(f.name, g) for g in globs)
    ]

    assert runtime, "the re-included folders hold the run-time code"
    assert not dropped, f"these would be left out of the image: {dropped}"


def test_project_venv_uses_the_python_of_python_version():
    pinned = (ROOT / ".python-version").read_text().strip()
    args = _dockerfile_args()

    assert args["AIRFLOW_IMAGE"].endswith(f"-python{pinned}")
    assert args["PROJECT_PYTHON"].endswith(f"/python{pinned}")


def test_image_environment_is_documented_in_env_example():
    """The image sets what the DAG and JPype read; each name is an `.env.example` entry."""
    documented = set(TEMPLATE_LINE.findall((ROOT / ".env.example").read_text()))
    image_env = set(ENV_LINE.findall(DOCKERFILE.read_text()))

    assert {"PROJECT_ROOT", "PYTHON_BIN", "JAVA_HOME"} <= image_env
    assert image_env <= documented
