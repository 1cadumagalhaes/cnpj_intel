#!/usr/bin/env bash
# Pacotes base do Ubuntu/Debian dentro do WSL2: git, curl, jq, make, gh e inotify.
# Idempotente: pode rodar quantas vezes quiser.
set -euo pipefail

LOG_TAG='[01-base-apt]'
PACKAGES=(
  git curl ca-certificates gnupg unzip tar jq make build-essential
  openssh-client bash-completion iproute2 netcat-openbsd
)
GH_KEYRING=/etc/apt/keyrings/githubcli-archive-keyring.gpg
GH_SOURCES=/etc/apt/sources.list.d/github-cli.list
SYSCTL_FILE=/etc/sysctl.d/99-cnpj-intel-inotify.conf
SYSCTL_CONTENT='# Limites de inotify para o cluster k3d (k3s + Airflow + Pods).
fs.inotify.max_user_instances=512
fs.inotify.max_user_watches=524288'

log() { printf '\033[1;34m%s\033[0m %s\n' "$LOG_TAG" "$*"; }
warn() { printf '\033[1;33m%s\033[0m %s\n' "$LOG_TAG" "$*" >&2; }
die() {
  warn "$*"
  exit 1
}

require_linux() {
  [[ "$(uname -s)" == 'Linux' ]] || die "Este script precisa de Linux/WSL2 (detectado: $(uname -s))."
  command -v apt-get >/dev/null 2>&1 || die 'apt-get não encontrado: use Ubuntu/Debian no WSL2.'
  command -v sudo >/dev/null 2>&1 || die 'sudo não encontrado: instale e configure o sudo.'
}

install_packages() {
  log "apt-get update + instalação de ${#PACKAGES[@]} pacotes base"
  sudo apt-get update -qq
  sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "${PACKAGES[@]}"
}

install_gh() {
  if [[ -x /usr/bin/gh ]]; then
    log "gh já instalado: $(/usr/bin/gh --version | sed -n '1p')"
    return 0
  fi
  log 'instalando GitHub CLI pelo repositório oficial cli.github.com'
  sudo install -d -m 0755 /etc/apt/keyrings
  curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg |
    sudo tee "$GH_KEYRING" >/dev/null
  sudo chmod go+r "$GH_KEYRING"
  printf 'deb [arch=%s signed-by=%s] https://cli.github.com/packages stable main\n' \
    "$(dpkg --print-architecture)" "$GH_KEYRING" |
    sudo tee "$GH_SOURCES" >/dev/null
  sudo apt-get update -qq
  sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends gh
  log "gh instalado: $(gh --version | sed -n '1p')"
}

configure_git() {
  # Evita CRLF vazando do Windows para o repositório (o .gitattributes já fixa eol=lf).
  git config --global core.autocrlf input
  git config --global core.eol lf
  log 'git config --global core.autocrlf=input core.eol=lf aplicado'
}

apply_inotify() {
  sudo sysctl -w fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288 >/dev/null
  local current=''
  current="$(sudo cat "$SYSCTL_FILE" 2>/dev/null || true)"
  if [[ "$current" == "$SYSCTL_CONTENT" ]]; then
    log "$SYSCTL_FILE já está atualizado"
  else
    printf '%s\n' "$SYSCTL_CONTENT" | sudo tee "$SYSCTL_FILE" >/dev/null
    log "$SYSCTL_FILE criado (persiste após reboot do WSL2)"
  fi
  log "inotify: max_user_instances=$(cat /proc/sys/fs/inotify/max_user_instances) max_user_watches=$(cat /proc/sys/fs/inotify/max_user_watches)"
}

main() {
  require_linux
  install_packages
  install_gh
  configure_git
  apply_inotify
  log 'concluído. Abra um novo terminal (ou rode exec bash) para refletir o PATH.'
}

main "$@"
