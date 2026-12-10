#!/usr/bin/env bash
# Bootstrap completo do ambiente WSL2 (Ubuntu/Debian) para o lab k3d do cnpj-intel.
#
# Uso:
#   bash tools/wsl/install-all.sh                 # instala tudo (01 → 02 → 03 → 04)
#   bash tools/wsl/install-all.sh --check-only    # auditoria read-only, sempre exit 0
#   bash tools/wsl/install-all.sh --no-apt        # pula 01-base-apt.sh
#   bash tools/wsl/install-all.sh --force         # repassa --force para 02 e 03
#   bash tools/wsl/install-all.sh --write-wslconfig  # repassa para 04
#   bash tools/wsl/install-all.sh --sync-repo     # roda uv sync + cnpj-lab preflight no fim
set -euo pipefail

LOG_TAG='[install-all]'
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/../.." && pwd)"

CHECK_ONLY=0
NO_APT=0
FORCE=0
WRITE_WSLCONFIG=0
SYNC_REPO=0
STRICT=0

OK_COUNT=0
WARN_COUNT=0
MISS_COUNT=0

log() { printf '\033[1;34m%s\033[0m %s\n' "$LOG_TAG" "$*"; }
warn() { printf '\033[1;33m%s\033[0m %s\n' "$LOG_TAG" "$*" >&2; }
die() {
  warn "$*"
  exit 1
}

usage() {
  cat <<EOF
uso: $(basename "$0") [flags]

  --check-only        audita o ambiente sem alterar nada (exit 0, salvo --strict)
  --no-apt            não roda 01-base-apt.sh
  --force            repassa --force para 02-install-k8s-tools.sh e 03-install-python-dbt.sh
  --write-wslconfig   repassa --write-wslconfig para 04-configure-shell.sh
  --sync-repo         roda 'uv sync --locked --all-groups' e 'uv run cnpj-lab preflight' no fim
  --strict            em --check-only, retorna exit 1 se houver [WARN] ou [MISS]
  -h, --help          esta ajuda
EOF
}

while (($# > 0)); do
  case "$1" in
    --check-only) CHECK_ONLY=1 ;;
    --no-apt) NO_APT=1 ;;
    --force) FORCE=1 ;;
    --write-wslconfig) WRITE_WSLCONFIG=1 ;;
    --sync-repo) SYNC_REPO=1 ;;
    --strict) STRICT=1 ;;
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

ok() {
  printf '[OK]   %s: %s\n' "$1" "$2"
  OK_COUNT=$((OK_COUNT + 1))
}
warn_item() {
  printf '[WARN] %s: %s\n' "$1" "$2"
  WARN_COUNT=$((WARN_COUNT + 1))
}
miss() {
  printf '[MISS] %s: %s\n' "$1" "$2"
  MISS_COUNT=$((MISS_COUNT + 1))
}

# check_tool <nome> <required|optional> <versão-alvo|any> [args de versão...]
check_tool() {
  local name="$1" level="$2" target="$3"
  shift 3
  local resolved='' version=''
  resolved="$(command -v "$name" 2>/dev/null || true)"
  if [[ -z "$resolved" ]]; then
    if [[ "$level" == 'required' ]]; then
      miss "$name" "não encontrado no PATH (alvo: $target)"
    else
      warn_item "$name" "não encontrado no PATH (opcional; alvo: $target)"
    fi
    return 0
  fi
  if [[ "${resolved,,}" == *.exe ]]; then
    miss "$name" "resolve para executável do Windows ($resolved) via interop: instale o binário Linux em ~/.local/bin"
    return 0
  fi
  version="$("$resolved" "$@" 2>&1 | sed -n '1p' | tr -d '\r' || true)"
  if [[ "$target" == 'any' || "$version" == *"$target"* ]]; then
    ok "$name" "$version ($resolved)"
  else
    warn_item "$name" "alvo $target, encontrado: $version ($resolved)"
  fi
}

check_platform() {
  local kernel arch
  kernel="$(uname -s)"
  arch="$(uname -m)"
  if [[ "$kernel" == 'Linux' ]]; then
    ok 'plataforma' "kernel Linux ($arch)"
  else
    miss 'plataforma' "esperado Linux/WSL2, encontrado $kernel"
  fi
  case "$arch" in
    x86_64 | amd64) ok 'arquitetura' 'amd64 (suportada)' ;;
    aarch64 | arm64) ok 'arquitetura' 'arm64 (suportada)' ;;
    *) warn_item 'arquitetura' "$arch não mapeada (esperado x86_64/aarch64)" ;;
  esac
  if grep -qi microsoft /proc/version 2>/dev/null; then
    ok 'wsl2' "detectado: $(sed -n '1p' /proc/version | tr -d '\r')"
  else
    warn_item 'wsl2' 'não é WSL2 (ok em Linux nativo; os passos do Docker Desktop não se aplicam)'
  fi
}

check_filesystem() {
  case "$PWD" in
    /mnt/*)
      miss 'repo_filesystem' "$PWD está em /mnt/ (DrvFs): clone em ~/work/... no ext4 do WSL2"
      ;;
    *) ok 'repo_filesystem' "filesystem nativo ($PWD)" ;;
  esac
}

check_docker() {
  local mem_bytes mem_gib
  if ! docker info >/dev/null 2>&1; then
    warn_item 'docker_daemon' 'docker info falhou: inicie o Docker Desktop e habilite WSL Integration'
    return 0
  fi
  ok 'docker_daemon' 'docker info acessível'
  mem_bytes="$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)"
  mem_gib="$(awk -v b="${mem_bytes:-0}" 'BEGIN { printf "%.1f", b / 1073741824 }')"
  if awk -v g="$mem_gib" 'BEGIN { exit !(g >= 6.0) }'; then
    ok 'docker_memory' "MemTotal=${mem_gib} GiB"
  else
    warn_item 'docker_memory' "MemTotal=${mem_gib} GiB (< 6 GiB): aumente memory=8GB em %UserProfile%\\.wslconfig"
  fi
}

check_inotify() {
  local instances watches
  instances="$(cat /proc/sys/fs/inotify/max_user_instances 2>/dev/null || echo '')"
  watches="$(cat /proc/sys/fs/inotify/max_user_watches 2>/dev/null || echo '')"
  if [[ -z "$instances" ]]; then
    warn_item 'inotify' 'sysctls de inotify indisponíveis'
  elif ((instances <= 128)); then
    warn_item 'inotify' "max_user_instances=$instances (<= 128): rode 01-base-apt.sh ou sudo sysctl -w fs.inotify.max_user_instances=512"
  else
    ok 'inotify' "max_user_instances=$instances, max_user_watches=$watches"
  fi
}

run_checks() {
  log 'auditoria read-only do ambiente (nada será modificado)'
  check_platform
  check_filesystem
  check_tool git required any --version
  check_tool make required any --version
  check_tool jq required any --version
  check_tool gh required any --version
  check_tool docker required any --version
  check_tool k3d required v5.9.0 version
  check_tool kubectl required v1.37.3 version --client
  check_tool helm required v4.3.0 version --short
  check_tool kubeconform optional v0.6.7 -v
  check_tool uv optional any --version
  check_tool python3.13 optional 3.13 --version
  check_tool dbt optional 'dbt-fusion 2.0.0-preview.175' --version
  check_docker
  check_inotify
  printf 'Summary: %d ok, %d warn, %d miss\n' "$OK_COUNT" "$WARN_COUNT" "$MISS_COUNT"
  if ((STRICT == 1 && (WARN_COUNT > 0 || MISS_COUNT > 0))); then
    warn 'modo --strict: há [WARN] ou [MISS], retornando exit 1'
    return 1
  fi
  return 0
}

run_install() {
  if ((NO_APT == 1)); then
    log '--no-apt: pulando 01-base-apt.sh'
  else
    bash "$SCRIPT_DIR/01-base-apt.sh"
  fi
  local args=()
  ((FORCE == 1)) && args+=(--force)
  bash "$SCRIPT_DIR/02-install-k8s-tools.sh" ${args[@]+"${args[@]}"}
  bash "$SCRIPT_DIR/03-install-python-dbt.sh" ${args[@]+"${args[@]}"}
  local shell_args=()
  ((WRITE_WSLCONFIG == 1)) && shell_args+=(--write-wslconfig)
  bash "$SCRIPT_DIR/04-configure-shell.sh" ${shell_args[@]+"${shell_args[@]}"}
  if ((SYNC_REPO == 1)); then
    if [[ -f "$REPO_ROOT/pyproject.toml" && -f "$REPO_ROOT/uv.lock" && "$PWD" == "$REPO_ROOT" ]]; then
      log "sincronizando o repositório em $REPO_ROOT"
      (cd "$REPO_ROOT" && uv sync --locked --all-groups && uv run cnpj-lab preflight)
    else
      warn_item 'sync-repo' "rode da raiz do repositório ($REPO_ROOT) para 'uv sync' + 'cnpj-lab preflight'"
    fi
  fi
  log "concluído. Rode 'exec bash' para recarregar o PATH e depois 'uv sync --locked --all-groups'."
}

main() {
  if ((CHECK_ONLY == 1)); then
    run_checks
    return $?
  fi
  if ((NO_APT == 1)); then
    log '--no-apt: 01-base-apt.sh será ignorado'
  fi
  run_install
}

main "$@"
