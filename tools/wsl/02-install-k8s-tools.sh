#!/usr/bin/env bash
# Instala kubectl, k3d, helm e kubeconform (binários Linux nativos) em ~/.local/bin.
# Uso: 02-install-k8s-tools.sh [--force]
set -euo pipefail

LOG_TAG='[02-install-k8s-tools]'
LOCAL_BIN="$HOME/.local/bin"
KUBECTL_VERSION='v1.37.3'
K3D_VERSION='v5.9.0'
HELM_VERSION='v4.3.0'
KUBECONFORM_VERSION='v0.6.7'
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

case "$(uname -m)" in
  x86_64 | amd64) ARCH='amd64' ;;
  aarch64 | arm64) ARCH='arm64' ;;
  *) die "arquitetura não suportada: $(uname -m) (esperado x86_64 ou aarch64)" ;;
esac

WORK=''
cleanup() {
  [[ -n "$WORK" && -d "$WORK" ]] && rm -rf "$WORK"
  return 0
}
trap cleanup EXIT

# version_matches <bin> <trecho-da-versao> [args...]
version_matches() {
  local bin="$1" pattern="$2"
  shift 2
  [[ -x "$LOCAL_BIN/$bin" ]] || return 1
  local out
  out="$("$LOCAL_BIN/$bin" "$@" 2>&1 || true)"
  [[ "$out" == *"$pattern"* ]]
}

install_kubectl() {
  if ((FORCE == 0)) && version_matches kubectl "$KUBECTL_VERSION" version --client; then
    log "kubectl $KUBECTL_VERSION já presente em $LOCAL_BIN"
    return 0
  fi
  local base="https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${ARCH}"
  log "baixando kubectl $KUBECTL_VERSION (linux/$ARCH)"
  curl -fsSL -o "$WORK/kubectl" "$base/kubectl"
  curl -fsSL -o "$WORK/kubectl.sha256" "$base/kubectl.sha256"
  printf '%s  kubectl\n' "$(cat "$WORK/kubectl.sha256")" >"$WORK/kubectl.checksum"
  (cd "$WORK" && sha256sum -c --quiet kubectl.checksum)
  install -m 0755 "$WORK/kubectl" "$LOCAL_BIN/kubectl"
  log "kubectl instalado: $("$LOCAL_BIN/kubectl" version --client | sed -n '1p')"
}

install_k3d() {
  if ((FORCE == 0)) && version_matches k3d "$K3D_VERSION" version; then
    log "k3d $K3D_VERSION já presente em $LOCAL_BIN"
    return 0
  fi
  local asset="k3d-linux-${ARCH}"
  local base="https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}"
  log "baixando k3d $K3D_VERSION (linux/$ARCH)"
  curl -fsSL -o "$WORK/$asset" "$base/$asset"
  curl -fsSL -o "$WORK/k3d-checksums.txt" "$base/checksums.txt"
  grep -E "  _dist/${asset}\$" "$WORK/k3d-checksums.txt" | sed 's|_dist/||' >"$WORK/k3d.checksum"
  [[ -s "$WORK/k3d.checksum" ]] || die 'checksum do k3d não encontrado em checksums.txt'
  (cd "$WORK" && sha256sum -c --quiet k3d.checksum)
  install -m 0755 "$WORK/$asset" "$LOCAL_BIN/k3d"
  log "k3d instalado: $("$LOCAL_BIN/k3d" version | sed -n '1p')"
}

install_helm() {
  if ((FORCE == 0)) && version_matches helm "$HELM_VERSION" version --short; then
    log "helm $HELM_VERSION já presente em $LOCAL_BIN"
    return 0
  fi
  local tgz="helm-${HELM_VERSION}-linux-${ARCH}.tar.gz"
  log "baixando helm $HELM_VERSION (linux/$ARCH)"
  curl -fsSL -o "$WORK/$tgz" "https://get.helm.sh/$tgz"
  curl -fsSL -o "$WORK/$tgz.sha256sum" "https://get.helm.sh/$tgz.sha256sum"
  (cd "$WORK" && sha256sum -c --quiet "$tgz.sha256sum")
  mkdir -p "$WORK/helm"
  tar -xzf "$WORK/$tgz" -C "$WORK/helm" "linux-${ARCH}/helm"
  install -m 0755 "$WORK/helm/linux-${ARCH}/helm" "$LOCAL_BIN/helm"
  log "helm instalado: $("$LOCAL_BIN/helm" version --short)"
}

install_kubeconform() {
  if ((FORCE == 0)) && version_matches kubeconform "$KUBECONFORM_VERSION" -v; then
    log "kubeconform $KUBECONFORM_VERSION já presente em $LOCAL_BIN"
    return 0
  fi
  local tgz="kubeconform-linux-${ARCH}.tar.gz"
  local base="https://github.com/yannh/kubeconform/releases/download/${KUBECONFORM_VERSION}"
  log "baixando kubeconform $KUBECONFORM_VERSION (linux/$ARCH)"
  curl -fsSL -o "$WORK/$tgz" "$base/$tgz"
  curl -fsSL -o "$WORK/KUBECONFORM-CHECKSUMS" "$base/CHECKSUMS"
  grep -E "  ${tgz}\$" "$WORK/KUBECONFORM-CHECKSUMS" >"$WORK/kubeconform.checksum"
  [[ -s "$WORK/kubeconform.checksum" ]] || die 'checksum do kubeconform não encontrado em CHECKSUMS'
  (cd "$WORK" && sha256sum -c --quiet kubeconform.checksum)
  mkdir -p "$WORK/kubeconform"
  tar -xzf "$WORK/$tgz" -C "$WORK/kubeconform" kubeconform
  install -m 0755 "$WORK/kubeconform/kubeconform" "$LOCAL_BIN/kubeconform"
  log "kubeconform instalado: $("$LOCAL_BIN/kubeconform" -v)"
}

main() {
  [[ "$(uname -s)" == 'Linux' ]] || die "Este script precisa de Linux/WSL2 (detectado: $(uname -s))."
  mkdir -p "$LOCAL_BIN"
  WORK="$(mktemp -d)"
  log "alvo: $LOCAL_BIN (linux/$ARCH)"
  install_kubectl
  install_k3d
  install_helm
  install_kubeconform
  log "garanta $LOCAL_BIN no início do PATH: tools/wsl/04-configure-shell.sh"
}

main "$@"
