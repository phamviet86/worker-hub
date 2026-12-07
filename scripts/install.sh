#!/usr/bin/env bash
set -euo pipefail
unset CDPATH
src="$(cd -- "$(dirname -- "$0")/.." && pwd -P)"
install_home="${WORKER_HUB_HOME:-$HOME/.worker-hub}"
case "$install_home" in
  '~') install_home="$HOME" ;;
  '~/'*) install_home="$HOME/${install_home#\~/}" ;;
esac
mkdir -p -- "$install_home"
cd -- "$install_home"
if [[ "$(pwd -P)" != "$src" ]]; then
  rsync -rlt --exclude __pycache__ "$src/hub" "$src/scripts" "$src/pyproject.toml" "$src/README.md" "$src/LICENSE" ./
fi
if [[ ! -x .venv/bin/python ]]; then
  python3.12 -m venv .venv
fi
.venv/bin/python -m pip install -e . 'claude-agent-sdk==0.2.190' 'agent-client-protocol==1.1.0'
printf 'Run %q with claude or codex to register worker-hub.\n' "$(pwd -P)/scripts/register.sh"
