#!/usr/bin/env bash
# Ajusta o PATH do shell e valida o ambiente WSL2 (binários Linux, não .exe do Windows).
# Uso: 04-configure-shell.sh [--write-wslconfig]
set -euo pipefail

LOG_TAG='[04-configure-shell]'
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
WSLCONFIG_TEMPLATE="$SCRIPT_DIR/wslconfig.example"
BLOCK_BEGIN='# >>> cnpj-intel wsl >>>'
BLOCK_END='# <<< cnpj-intel wsl <<<'
BLOCK_CONTENT="$BLOCK_BEGIN
# Binários Linux nativos (~/.local/bin) antes de qualquer .exe herdado do Windows.
case \":\$PATH:\" in
  *\":\$HOME/.local/bin:\"*) ;;
  *) export PATH=\"\$HOME/.local/bin:\$PATH\" ;;
esac
# dbt 2.0 GA marca o adapter postgres como experimental; sem a flag o dbt parse falha (dbt1005).
export DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true
$BLOCK_END"
WRITE_WSLCONFIG=0
WARNINGS=0

log() { printf '\033[1;34m%s\033[0m %s\n' "$LOG_TAG" "$*"; }
warn() {
  printf '\033[1;33m%s\033[0m %s\n' "$LOG_TAG" "$*" >&2
  WARNINGS=$((WARNINGS + 1))
}
die() {
  printf '\033[1;31m%s\033[0m %s\n' "$LOG_TAG" "$*" >&2
  exit 1
}

usage() {
  printf 'uso: %s [--write-wslconfig]\n' "$(basename "$0")"
}

while (($# > 0)); do
  case "$1" in
    --write-wslconfig) WRITE_WSLCONFIG=1 ;;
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

configure_rc() {
  local rc="$1"
  [[ -f "$rc" ]] || return 0
  if grep -qF "$BLOCK_BEGIN" "$rc"; then
    log "bloco cnpj-intel já presente em $rc"
    return 0
  fi
  {
    printf '\n%s\n' "$BLOCK_CONTENT"
  } >>"$rc"
  log "PATH com ~/.local/bin adicionado ao início em $rc"
}

check_filesystem() {
  case "$PWD" in
    /mnt/*)
      warn "você está em $PWD (filesystem do Windows via /mnt): clone em ~/work/... no ext4 do WSL2, senão chmod 600 falha e o I/O degrada"
      ;;
    *) log "filesystem nativo: $PWD" ;;
  esac
}

check_binaries() {
  local binary resolved
  for binary in docker kubectl helm k3d; do
    resolved="$(command -v "$binary" 2>/dev/null || true)"
    if [[ -z "$resolved" ]]; then
      warn "$binary não encontrado no PATH: rode tools/wsl/02-install-k8s-tools.sh"
    elif [[ "${resolved,,}" == *.exe ]]; then
      warn "$binary aponta para o executável do Windows ($resolved): rode tools/wsl/02-install-k8s-tools.sh e reabra o terminal"
    else
      log "$binary -> $resolved"
    fi
  done
}

check_docker() {
  if docker info >/dev/null 2>&1; then
    log 'docker info ok (daemon alcançável)'
  else
    warn 'docker info falhou: abra o Docker Desktop no Windows e habilite Settings → Resources → WSL Integration para esta distro'
  fi
}

write_wslconfig() {
  [[ -f "$WSLCONFIG_TEMPLATE" ]] || die "template ausente: $WSLCONFIG_TEMPLATE"
  local winprofile target
  winprofile="$(cmd.exe /c echo '%USERPROFILE%' 2>/dev/null | tr -d '\r' || true)"
  if [[ -z "$winprofile" || "$winprofile" == *'%USERPROFILE%'* ]]; then
    warn 'não foi possível descobrir %USERPROFILE% via cmd.exe; copie tools/wsl/wslconfig.example manualmente para %UserProfile%\.wslconfig'
    return 0
  fi
  if command -v wslpath >/dev/null 2>&1; then
    target="$(wslpath -u "$winprofile" 2>/dev/null || true)"
  fi
  [[ -n "${target:-}" ]] || target="/mnt/c/Users/${winprofile##*\\}"
  if [[ ! -d "$target" ]]; then
    warn "diretório do perfil Windows não encontrado ($target); copie o template manualmente"
    return 0
  fi
  if [[ -f "$target/.wslconfig" ]]; then
    local backup
    backup="$target/.wslconfig.bak.$(date +%Y%m%d%H%M%S)"
    cp -f "$target/.wslconfig" "$backup"
    log "backup do .wslconfig existente: $backup"
  fi
  cp -f "$WSLCONFIG_TEMPLATE" "$target/.wslconfig"
  log "escrito $target/.wslconfig — rode 'wsl --shutdown' no PowerShell e reabra o terminal"
}

main() {
  [[ "$(uname -s)" == 'Linux' ]] || die "Este script precisa de Linux/WSL2 (detectado: $(uname -s))."
  configure_rc "$HOME/.bashrc"
  configure_rc "$HOME/.zshrc"
  check_filesystem
  check_binaries
  check_docker
  if ((WRITE_WSLCONFIG == 1)); then
    write_wslconfig
  else
    log 'para aplicar %UserProfile%\.wslconfig: bash tools/wsl/04-configure-shell.sh --write-wslconfig'
  fi
  log "concluído com $WARNINGS aviso(s). Rode 'exec bash' para recarregar o PATH."
}

main "$@"
