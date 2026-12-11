"""Tests for scripts/llm_smoke.py without any network (S0-4)

The script makes a paid call, so its gate matters most: without ``REAI_LIVE_LLM=1`` it must send
nothing. The client is pointed at a closed local port with a dummy key, so a call that slipped past
the gate would end in a connection error (exit 1), not the refusal (exit 2) these tests expect.
``run_smoke`` against the local Responses API server is in
``tests/integration/test_llm_smoke_cli_integration.py``.

``scripts`` is not a package, so the module is loaded by file path (as in
``tests/unit/test_assign_dept_cli.py``).
"""

import importlib.util
import socket
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "llm_smoke.py"


def _load_cli():
    spec = importlib.util.spec_from_file_location("_llm_smoke_cli", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def cli():
    return _load_cli()


@pytest.fixture
def closed_api(monkeypatch):
    """A dummy key and a base URL on a local port nothing listens on."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    monkeypatch.setenv("OPENAI_BASE_URL", f"http://127.0.0.1:{port}/v1")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-dummy-not-a-key")


@pytest.mark.parametrize("value", [None, "", "0", "true", "yes"])
def test_refuses_without_the_live_switch(cli, closed_api, monkeypatch, tmp_path, capsys, value):
    if value is None:
        monkeypatch.delenv(cli.LIVE_ENV, raising=False)
    else:
        monkeypatch.setenv(cli.LIVE_ENV, value)
    fixture = tmp_path / "fixture.json"

    code = cli.main(["--role", "summary", "--save-fixture", str(fixture)])

    assert code == cli.EXIT_USAGE
    captured = capsys.readouterr()
    assert "REAI_LIVE_LLM=1" in captured.err
    assert "nothing was sent" in captured.err
    assert captured.out == ""
    assert not fixture.exists()


def test_refuses_the_live_switch_from_the_checkouts_env(cli, closed_api, monkeypatch, tmp_path, capsys):
    """Importing src.gold.action_analyzer loads the checkout's .env, so a REAI_LIVE_LLM written there
    is already in os.environ when main() runs. The switch is per run, from the shell: refuse it."""
    dotenv = tmp_path / ".env"
    dotenv.write_text("export REAI_LIVE_LLM=1\n", encoding="utf-8")
    monkeypatch.setattr(cli, "DOTENV_PATH", dotenv)
    monkeypatch.setenv(cli.LIVE_ENV, "1")  # what load_dotenv left behind
    fixture = tmp_path / "fixture.json"

    code = cli.main(["--role", "summary", "--save-fixture", str(fixture)])

    assert code == cli.EXIT_USAGE
    captured = capsys.readouterr()
    assert ".env" in captured.err and cli.LIVE_ENV in captured.err
    assert "nothing was sent" in captured.err
    assert captured.out == ""
    assert not fixture.exists()


def test_live_switch_from_the_shell_passes_the_gate(cli, closed_api, monkeypatch, tmp_path, capsys):
    """With the switch only in the shell the gate opens; the call then fails on the closed port (exit 1),
    which shows it was attempted and not refused."""
    dotenv = tmp_path / ".env"
    dotenv.write_text("OTHER=x\n", encoding="utf-8")
    monkeypatch.setattr(cli, "DOTENV_PATH", dotenv)
    monkeypatch.setenv(cli.LIVE_ENV, "1")

    code = cli.main(["--role", "summary"])

    assert code == cli.EXIT_FAILED
    assert "refused" not in capsys.readouterr().err


def test_role_is_required(cli):
    with pytest.raises(SystemExit) as excinfo:
        cli.build_arg_parser().parse_args([])
    assert excinfo.value.code == cli.EXIT_USAGE


def test_help_documents_the_exit_codes(cli):
    help_text = cli.build_arg_parser().format_help()

    for code in (cli.EXIT_OK, cli.EXIT_FAILED, cli.EXIT_USAGE):
        assert f"  {code}  " in help_text
    assert cli.LIVE_ENV in help_text


def test_synthetic_input_is_one_korean_sentence(cli):
    assert cli.SYNTHETIC_REVIEW.count(".") == 1 and cli.SYNTHETIC_REVIEW.endswith(".")
    assert any("가" <= ch <= "힣" for ch in cli.SYNTHETIC_REVIEW)
