# worker-hub

An MCP server that lets Claude Code manage workers of several agent runtimes with one set of tools. Python 3.12, FastMCP, stdio.

Read `docs/spec.md` before you change code. It is the contract of this project.

## Commands

- Set up: `python3.12 -m venv .venv`, then `.venv/bin/python -m pip install -e '.[dev]'`.
- Check: `.venv/bin/ruff check .` and `.venv/bin/python -m pytest -q`. Run both after every change.
- Live tests: `LIVE_RUNTIME=codex .venv/bin/python -m pytest -q -m live`. Run them only when the task says so.

## Rules

- The core in `hub/` imports a runtime only through the contract in `hub/runtimes/__init__.py`. No core code tests a runtime name.
- Keep the code small. Add no feature that `docs/spec.md` does not name.
- Install nothing outside the project `.venv`.
