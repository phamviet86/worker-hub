#!/usr/bin/env bash
set -euo pipefail
unset CDPATH
client="${1:-}"
if [[ $# == 1 && "$client" == antigravity ]]; then
  printf '%s\n' 'Antigravity is supported as a worker only.' >&2
  exit 2
fi
if [[ $# != 1 || ( "$client" != claude && "$client" != codex ) ]]; then
  printf 'Usage: %s <claude|codex>\n' "$0" >&2
  exit 2
fi
install_home="${WORKER_HUB_HOME:-$HOME/.worker-hub}"
case "$install_home" in
  '~') install_home="$HOME" ;;
  '~/'*) install_home="$HOME/${install_home#\~/}" ;;
esac
install_home="$(cd -- "$install_home" && pwd -P)"
python="$install_home/.venv/bin/python"
case "$client" in
  claude)
    claude mcp add --scope user worker-hub -e "WORKER_HUB_HOME=$install_home" -- "$python" -P -m hub.server
    ;;
  codex)
    codex mcp add worker-hub --env "WORKER_HUB_HOME=$install_home" -- "$python" -P -m hub.server
    ;;
esac
