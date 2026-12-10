#!/usr/bin/env bash
# Instala uv, Python 3.13 e dbt Fusion (não o dbt Python) em ~/.local/bin.
# Uso: 03-install-python-dbt.sh [--force]
set -euo pipefail

LOG_TAG='[03-install-python-dbt]'
LOCAL_BIN="$HOME/.local/bin"
UV_BIN="$LOCAL_BIN/uv"
DBT_BIN="$LOCAL_BIN/dbt"
PYTHON_VERSION='3.13'
DBT_FUSION_VERSION='2.0.0-preview.175'
FORCE=0

log() { printf '\033[1;34m%s\033[0m %s\n' "$LOG_TAG" "$*"; }
warn() { printf '\033[1;33m%s\033[0m %s\n' "$LOG_TAG" "$*" >&2; }
die() {
  warn "$*"
  exit 1
}

usage() {
  printf 'uso: %s [--force]\n' "$(basename "$0")"
}

while (($# > 0)); do
  case "$1" in
    --force) FORCE=1 ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      usage >&2
      die "flag desconhecida: $1"
      ;;
  esac
  shift
done

install_uv() {
  if ((FORCE == 0)) && [[ -x "$UV_BIN" ]]; then
    log "uv já instalado: $("$UV_BIN" --version)"
  else
    log 'instalando uv via https://astral.sh/uv/install.sh'
    curl -LsSf https://astral.sh/uv/install.sh | sh
    [[ -x "$UV_BIN" ]] || die "uv não apareceu em $UV_BIN após o instalador"
    log "uv instalado: $("$UV_BIN" --version)"
  fi
}

install_python() {
  log "garantindo Python $PYTHON_VERSION via uv"
  "$UV_BIN" python install "$PYTHON_VERSION"
  "$UV_BIN" python find "$PYTHON_VERSION" >/dev/null 2>&1 || die "Python $PYTHON_VERSION não encontrado após o install"
}

install_dbt_fusion() {
  local expected="dbt-fusion ${DBT_FUSION_VERSION}"
  local current=''
  if [[ -x "$DBT_BIN" ]]; then
    current="$("$DBT_BIN" --version 2>&1 | sed -n '1p' || true)"
  fi
  if ((FORCE == 0)) && [[ "$current" == *"$expected"* ]]; then
    log "dbt Fusion já instalado: $current"
    return 0
  fi
  log "instalando dbt Fusion $DBT_FUSION_VERSION (binário nativo, não o dbt Python)"
  curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh |
    bash -s -- --update --version "$DBT_FUSION_VERSION"
  [[ -x "$DBT_BIN" ]] || die "dbt não apareceu em $DBT_BIN após o instalador"
  local installed
  installed="$("$DBT_BIN" --version 2>&1 | sed -n '1p' || true)"
  [[ "$installed" == *"$expected"* ]] || die "esperado '$expected', encontrado '$installed'"
  log "dbt Fusion instalado: $installed"
}

main() {
  [[ "$(uname -s)" == 'Linux' ]] || die "Este script precisa de Linux/WSL2 (detectado: $(uname -s))."
  mkdir -p "$LOCAL_BIN"
  install_uv
  install_python
  install_dbt_fusion
  log 'concluído. Rode tools/wsl/04-configure-shell.sh e depois exec bash.'
}

main "$@"
