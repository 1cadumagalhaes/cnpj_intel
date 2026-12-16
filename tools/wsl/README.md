# Bootstrap do ambiente WSL2 (Windows) para o lab k3d

Scripts utilitários para preparar um terminal **Ubuntu no WSL2** capaz de rodar todo o
lab (`k3d` + Airflow + PostgreSQL) sem depender de binários `.exe` do Windows.

> **Regra de ouro:** clone o repositório **dentro do filesystem Linux** (`~/work/...`).
> Em `/mnt/c/...` o driver DrvFs/9p quebra `chmod 600` (exigido por `.local/k3d/kubeconfig`
> e `.local/secrets/*`) e degrada drasticamente o I/O do Docker e do PostgreSQL.

---

## Seção 1 — O que baixar / configurar no Windows (`.exe` / PowerShell)

| Item | Onde | Obrigatório? | Por quê |
| --- | --- | --- | --- |
| **Docker Desktop for Windows** (`.exe`) | Windows | **Obrigatório** | Fornece o daemon Docker. Ative **Settings → General → Use the WSL 2 based engine** e **Settings → Resources → WSL Integration** para a sua distro Ubuntu. |
| **VS Code** (`.exe`) + extensão **WSL** | Windows | Recomendado | Editar o código no Windows com terminal e ferramentas rodando no Linux (`code .` dentro do WSL2 abre a janela certa). |
| **Tailscale for Windows** (`.exe`) | Windows | Opcional | Só se você for acessar as URLs do lab (`http://<host>:18080`, Grafana, Airflow) pela tailnet a partir de outra máquina. |
| **WSL2 + Ubuntu 24.04** | PowerShell (nativo) | **Obrigatório** | `wsl --install -d Ubuntu-24.04` (depois `wsl --set-default-version 2`). Não existe `.exe` para isso. |
| **`%UserProfile%\.wslconfig`** | Arquivo de texto no Windows | **Obrigatório** (memória) | Define `memory=8GB` para o daemon Docker. Modelo pronto em [`wslconfig.example`](wslconfig.example) — o script `04-configure-shell.sh --write-wslconfig` copia esse arquivo (com backup `.bak.<timestamp>`) para `C:\Users\<você>\.wslconfig`. Depois rode `wsl --shutdown` no PowerShell. |

Nada além disso precisa ser instalado no Windows: `kubectl`, `helm`, `k3d`, `uv` e `dbt`
são instalados como binários **Linux nativos** dentro do WSL2.

---

## Seção 2 — O que os scripts instalam dentro do WSL2 (Linux nativo)

| Script | O que instala / configura | Versões |
| --- | --- | --- |
| [`01-base-apt.sh`](01-base-apt.sh) | Pacotes base via `apt-get`: `git`, `curl`, `ca-certificates`, `gnupg`, `unzip`, `tar`, `jq`, `make`, `build-essential`, `openssh-client`, `bash-completion`, `iproute2`, `netcat-openbsd`; **GitHub CLI** (`gh`) pelo repositório oficial `cli.github.com`; `git config --global core.autocrlf=input` e `core.eol=lf`; limites de `inotify` aplicados e persistidos em `/etc/sysctl.d/99-cnpj-intel-inotify.conf` | pacotes da distro; `fs.inotify.max_user_instances=512`, `fs.inotify.max_user_watches=524288` |
| [`02-install-k8s-tools.sh`](02-install-k8s-tools.sh) | Binários Linux em `~/.local/bin` (antes de qualquer `.exe` do Windows), com checksum oficial e `--force` para reinstalar | `kubectl v1.37.3`, `k3d v5.9.0`, `helm v4.3.0`, `kubeconform v0.6.7` |
| [`03-install-python-dbt.sh`](03-install-python-dbt.sh) | `uv` em `~/.local/bin`, Python gerenciado pelo `uv` e **dbt Fusion** (binário nativo, *não* o dbt Python) | `uv` (última), Python `3.13`, `dbt 2.0.18` (GA) |
| [`04-configure-shell.sh`](04-configure-shell.sh) | bloco idempotente em `~/.bashrc` (e `~/.zshrc` se existir) que garante `~/.local/bin` no início do `$PATH` e exporta `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true` (obrigatório para o adapter `postgres` no dbt 2.0 GA); valida `/mnt/`, `docker info` e se `docker`/`kubectl`/`helm`/`k3d` apontam para `*.exe`; opcionalmente escreve `%UserProfile%\.wslconfig` | — |
| [`install-all.sh`](install-all.sh) | Orquestra `01 → 02 → 03 → 04`; `--check-only` faz auditoria read-only; `--no-apt`, `--force`, `--write-wslconfig`, `--sync-repo` | todas as acima |

Detalhes de implementação:

- Arquitetura detectada automaticamente: `x86_64` → `amd64`, `aarch64`/`arm64` → `arm64`.
- Tudo é idempotente: rodar de novo não reinstala o que já está na versão alvo (use `--force` para forçar).
- Download com verificação `sha256sum` contra o checksum publicado pelo projeto.
- Diretórios temporários são limpos via `trap ... EXIT`.

---

## Seção 3 — Passo a passo no terminal Ubuntu (WSL2)

### 3.1 Clonar no `ext4` (nunca em `/mnt/c`)

```bash
mkdir -p ~/work && cd ~/work
git clone https://github.com/1cadumagalhaes/orquestracao-em-escala-com-kubernetes.git
cd orquestracao-em-escala-com-kubernetes
```

### 3.2 Rodar o bootstrap

```bash
bash tools/wsl/install-all.sh
```

Isso executa, em ordem: pacotes base + `gh` + `inotify` (`01`), binários Kubernetes (`02`),
`uv` + Python 3.13 + dbt Fusion (`03`) e configuração de shell (`04`).

Prefere ir passo a passo? Equivalentes:

```bash
bash tools/wsl/01-base-apt.sh
bash tools/wsl/02-install-k8s-tools.sh          # aceita --force
bash tools/wsl/03-install-python-dbt.sh         # aceita --force
bash tools/wsl/04-configure-shell.sh            # aceita --write-wslconfig
```

Antes de instalar qualquer coisa, ou para diagnosticar depois:

```bash
bash tools/wsl/install-all.sh --check-only      # não altera nada; imprime [OK]/[WARN]/[MISS]
bash tools/wsl/install-all.sh --check-only --strict   # exit 1 se houver WARN/MISS (bom para gate)
```

### 3.3 Recarregar o shell e verificar o PATH

```bash
exec bash
command -v docker kubectl helm k3d uv dbt     # todos devem apontar para caminhos Linux
```

Se algum comando terminar em `.exe`, o PATH herdado do Windows venceu: rode
`bash tools/wsl/04-configure-shell.sh` e reabra o terminal.

### 3.4 Sincronizar dependências e validar o ambiente

```bash
uv sync --locked --all-groups
uv run cnpj-lab preflight
```

O `preflight` falha de propósito se o repositório estiver em `/mnt/`, se algum binário do
WSL for `.exe`, ou se o daemon Docker não estiver acessível. Esperado em máquina saudável:

```text
Summary: 17 ok, 0 warn, 0 fail
```

Para rodar tudo (bootstrap + sync + preflight) em um comando, da raiz do repositório:

```bash
bash tools/wsl/install-all.sh --sync-repo
```

### 3.5 Problemas comuns

| Sintoma | Causa | Correção |
| --- | --- | --- |
| `docker info` falha | Docker Desktop parado ou sem WSL Integration | Abra o Docker Desktop → *Settings → Resources → WSL Integration* e habilite a distro |
| `chmod 600` não pega / I/O lento | Repositório em `/mnt/c` | Mova para `~/work/...` no ext4 |
| `too many open files` no k3s | `inotify` baixo | `bash tools/wsl/01-base-apt.sh` (aplica e persiste os limites) |
| `MemTotal` < 6 GiB | `.wslconfig` sem `memory` | `bash tools/wsl/04-configure-shell.sh --write-wslconfig` e depois `wsl --shutdown` no PowerShell |
| `dbt` não é o Fusion | dbt Python instalado antes | `bash tools/wsl/03-install-python-dbt.sh --force` |
