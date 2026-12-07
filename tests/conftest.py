import os
import shlex
import sys
from pathlib import Path

import pytest

from hub import isolation


@pytest.fixture(autouse=True)
def offline_environment(monkeypatch, request, tmp_path):
    if not request.node.get_closest_marker("live"):
        monkeypatch.setattr(isolation, "process_table", lambda: {os.getppid(): (1, "offline test client")})
        monkeypatch.delenv("WORKER_HUB_INSIDE", raising=False)
        monkeypatch.setenv("CLAUDE_BIN", str(tmp_path / "no-live-claude"))
        monkeypatch.setenv("AGY_BIN", str(tmp_path / "no-live-agy"))


@pytest.fixture
def stdio_env(tmp_path):
    # The managed test environment denies the platform ps executable.
    bin_dir = tmp_path / "test-bin"
    bin_dir.mkdir()
    ps = bin_dir / "ps"
    ps.write_text('#!/bin/sh\nprintf "%s\\n" "$HUB_TEST_PROCESSES"\n')
    ps.chmod(0o755)
    return {
        "PATH": str(bin_dir) + os.pathsep + os.environ["PATH"],
        "HUB_TEST_PROCESSES": f"{os.getpid()} 1 offline-test-client",
        "HUB_TEST_CLIENT_PID": str(os.getpid()),
        "WORKER_HUB_HOME": str(tmp_path / "state"),
        "CLAUDE_BIN": os.environ["CLAUDE_BIN"],
        "AGY_BIN": os.environ["AGY_BIN"],
    }


@pytest.fixture
def fake_codex(tmp_path, monkeypatch):
    state = tmp_path / "fake-state"
    state.mkdir()
    cli = tmp_path / "codex"
    script = Path(__file__).with_name("fake_codex.py")
    cli.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(script))} \"$@\"\n")
    cli.chmod(0o755)
    monkeypatch.setenv("CODEX_BIN", str(cli))
    monkeypatch.setenv("FAKE_CODEX_STATE", str(state))
    return state


@pytest.fixture
def fake_claude(tmp_path, monkeypatch):
    state = tmp_path / "claude-state"
    state.mkdir()
    cli = tmp_path / "claude"
    script = Path(__file__).with_name("fake_claude.py")
    cli.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(script))} \"$@\"\n")
    cli.chmod(0o755)
    monkeypatch.setenv("CLAUDE_BIN", str(cli))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(state))
    return state


@pytest.fixture
def fake_agy(tmp_path, monkeypatch):
    state = tmp_path / "agy-state"
    state.mkdir()
    cli = tmp_path / "agy"
    script = Path(__file__).with_name("fake_agy.py")
    cli.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(script))} \"$@\"\n")
    cli.chmod(0o755)
    monkeypatch.setenv("AGY_BIN", str(cli))
    monkeypatch.setenv("XDG_STATE_HOME", str(state))
    return state
