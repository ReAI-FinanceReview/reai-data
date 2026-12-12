import re
from pathlib import Path

import yaml
from dotenv.main import DotEnv
from sqlalchemy.engine import make_url

from src.utils.reset_guard import (
    BOOTSTRAP_CLUSTER_NAMES,
    DEV_CLUSTER_NAME,
    TEST_CLUSTER_NAME,
    TEST_CLUSTER_NAMES,
)


ROOT = Path(__file__).resolve().parents[2]


def load_compose():
    compose_path = ROOT / "docker-compose.yml"
    assert compose_path.exists(), "docker-compose.yml must exist for local development"
    return yaml.safe_load(compose_path.read_text())


# Both of Compose's default forms (`:-` and `-`). This reads the compose file only;
# python-dotenv understands `:-` alone, so the env template is checked by resolving
# it instead. Searching rather than matching the whole host side keeps a bind-address
# prefix in front of the port valid.
POSTGRES_PORT_DEFAULT = re.compile(r"\$\{POSTGRES_PORT:?-(\d+)\}")


def compose_postgres_host_port_default() -> str:
    """Read the default host port from the compose postgres port mapping.

    Returns "5432" for ``${POSTGRES_PORT:-5432}:5432`` and for the
    bind-address form ``127.0.0.1:${POSTGRES_PORT:-5432}:5432``.
    """
    compose = load_compose()
    mapping = compose["services"]["postgres"]["ports"][0]
    host_side = mapping.rsplit(":", 1)[0]

    match = POSTGRES_PORT_DEFAULT.search(host_side)
    assert match, (
        "postgres must publish through a POSTGRES_PORT default so the host port "
        f"can be moved off 5432: {mapping!r}"
    )
    return match.group(1)


def read_env_template(path: str) -> dict[str, str]:
    env_path = ROOT / path
    assert env_path.exists(), f"{path} must exist for local development"

    values = {}
    for line in env_path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key] = value
    return values


def test_compose_files_declare_postgres_and_no_object_storage_server():
    # Object storage is the OCI dev bucket (docs/oci-object-storage.md), not a local server (#153).
    compose = load_compose()
    test_compose = yaml.safe_load((ROOT / "docker-compose.test.yml").read_text())

    assert set(compose["services"]) == {"postgres"}
    assert set(compose["volumes"]) == {"postgres-data"}
    assert set(test_compose["services"]) == {"test-postgres"}
    assert set(test_compose["volumes"]) == {"test-postgres-data-pg17"}


def test_compose_files_start_postgres_with_the_reset_marker():
    """bootstrap and the test fixtures drop the public schema only on a server whose cluster_name
    is in src/utils/reset_guard.py (#113); the compose files are where that name is set."""
    compose = load_compose()
    test_compose = yaml.safe_load((ROOT / "docker-compose.test.yml").read_text())

    assert compose["services"]["postgres"]["command"] == [
        "postgres", "-c", f"cluster_name={DEV_CLUSTER_NAME}"
    ]
    assert test_compose["services"]["test-postgres"]["command"] == [
        "postgres", "-c", f"cluster_name={TEST_CLUSTER_NAME}"
    ]
    # The test session never accepts the dev stack, whose database holds development data.
    assert TEST_CLUSTER_NAMES == {TEST_CLUSTER_NAME}
    assert BOOTSTRAP_CLUSTER_NAMES == {DEV_CLUSTER_NAME, TEST_CLUSTER_NAME}


def test_postgres_port_is_exposed_for_host_use():
    compose = load_compose()

    # Deliberately not an exact-string match: overridability and the default are
    # asserted by compose_postgres_host_port_default(), so a later hardening edit
    # such as binding to 127.0.0.1 does not have to fight this line.
    postgres_ports = compose["services"]["postgres"]["ports"]
    assert len(postgres_ports) == 1
    assert postgres_ports[0].endswith(":5432")
    assert compose_postgres_host_port_default() == "5432"


def test_postgres_bind_address_has_its_own_optional_variable():
    """POSTGRES_HOST_IP is the documented way to publish on loopback only.

    It prefixes the host port through ${VAR:+...}, so unset it renders exactly as
    before (all interfaces), and it stays out of POSTGRES_PORT, which also fills
    the DATABASE_URL port. Dropping or renaming it would leave a documented
    `POSTGRES_HOST_IP=127.0.0.1` silently ignored.
    """
    mapping = load_compose()["services"]["postgres"]["ports"][0]
    host_side = mapping.rsplit(":", 1)[0]

    assert host_side.startswith("${POSTGRES_HOST_IP:+${POSTGRES_HOST_IP}:}"), mapping


def test_local_env_template_uses_the_local_database_and_the_dev_bucket():
    env = read_env_template(".env.local.example")

    # The port is not pinned here; test_local_env_template_derives_its_database_port
    # owns that contract so it can fail on its own.
    assert env["DATABASE_URL"].startswith("postgresql+psycopg2://reai:reai@localhost:")
    assert env["DATABASE_URL"].endswith("/reai")
    assert env["OCI_BUCKET"] == "reai-dev"


def resolve_env_file(env_path: Path) -> dict[str, str | None]:
    """Resolve an env file the way the app's load_dotenv() does.

    override=False is load_dotenv()'s default: a variable already in the process
    environment wins over the file, for the key itself and inside ${...}
    references. dotenv_values() resolves with override=True, so it would not show
    what the app sees. Nothing is written to os.environ.
    """
    return DotEnv(env_path, interpolate=True, override=False).dict()


def test_local_env_template_derives_its_database_port(monkeypatch, tmp_path):
    """DATABASE_URL must take its port from POSTGRES_PORT rather than hardcode one.

    A hardcoded port aims host-side tools at whatever already occupies it, and
    bootstrap_db.py opens with DROP SCHEMA public CASCADE. Compose reads
    POSTGRES_PORT from the same .env, so the documented flow -- edit that one line
    -- has to move the connection string as well.
    """
    template = ROOT / ".env.local.example"
    default_port = compose_postgres_host_port_default()
    monkeypatch.delenv("POSTGRES_PORT", raising=False)

    env = resolve_env_file(template)
    assert env["POSTGRES_PORT"] == default_port, (
        "the template must define POSTGRES_PORT with the compose default so Compose "
        f"and the app start from the same value: {env.get('POSTGRES_PORT')!r}"
    )
    assert make_url(env["DATABASE_URL"]).port == int(default_port)

    # The documented flow: change the POSTGRES_PORT line in a copied .env.
    moved = str(int(default_port) + 2)
    copied = tmp_path / ".env"
    copied.write_text(
        template.read_text().replace(
            f"POSTGRES_PORT={default_port}\n", f"POSTGRES_PORT={moved}\n"
        )
    )
    assert make_url(resolve_env_file(copied)["DATABASE_URL"]).port == int(moved), (
        "DATABASE_URL must follow the POSTGRES_PORT line; define it above "
        "DATABASE_URL and reference it instead of a literal port"
    )

    # A shell export wins over .env for Compose, so it must win for the app too.
    monkeypatch.setenv("POSTGRES_PORT", moved)
    assert make_url(resolve_env_file(template)["DATABASE_URL"]).port == int(moved)


def test_local_docs_explain_compose_startup():
    docs_path = ROOT / "docs" / "local-development.md"
    assert docs_path.exists(), "docs/local-development.md must exist"

    content = docs_path.read_text()
    assert "docker compose up -d" in content
    assert ".env.local.example" in content
    assert "Airflow" in content
    assert "docs/schema-management.md" in content
