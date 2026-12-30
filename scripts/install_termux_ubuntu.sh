#!/usr/bin/env bash
set -Eeuo pipefail
log() { printf '[termux-install] %s\n' "$*"; }
fail() { printf '[termux-install] ERROR: %s\n' "$*" >&2; exit 1; }
[[ "$(uname -m)" == "aarch64" ]] || fail "Expected 64-bit ARM (aarch64)."
command -v apt-get >/dev/null 2>&1 || fail "Run inside Ubuntu via proot-distro, not directly in Termux."
. /etc/os-release
[[ "${ID:-}" == "ubuntu" && "${VERSION_ID:-}" == "24.04" ]] || fail "Targets Ubuntu 24.04 only."
if [[ "$EUID" -eq 0 ]]; then
  SUDO=()
else
  command -v sudo >/dev/null 2>&1 || fail "Run as root or install sudo."
  SUDO=(sudo)
fi
export DEBIAN_FRONTEND=noninteractive
"${SUDO[@]}" apt-get update
"${SUDO[@]}" apt-get install -y --no-install-recommends build-essential cmake curl git libatlas-base-dev libffi-dev libgfortran5 libopenblas-dev libssl-dev pkg-config python3.12 python3.12-dev python3.12-venv python3-pip
ROOT="${FREQTRADE_DIR:-$HOME/freqtrade-mfp}"
BRANCH="${FREQTRADE_BRANCH:-gitpro-mfp}"
if [[ ! -d "$ROOT/.git" ]]; then
  git clone --branch "$BRANCH" --single-branch https://github.com/BL4Z3-exe/freqtrade-mfp.git "$ROOT"
else
  git -C "$ROOT" fetch origin "$BRANCH"
  git -C "$ROOT" checkout "$BRANCH"
  git -C "$ROOT" pull --ff-only origin "$BRANCH"
fi
cd "$ROOT"
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip wheel setuptools
python -m pip install -r requirements.txt
python -m pip install --no-deps -e .
python - <<'PY'
import platform, sys
from freqtrade.exchange import Mfp
assert sys.version_info >= (3, 12), sys.version
assert platform.machine() == "aarch64", platform.machine()
assert Mfp is not None
print(f"Python {sys.version.split()[0]} | {platform.machine()} | MFP exchange import OK")
PY
freqtrade --version
freqtrade create-userdir --userdir user_data
log "Installed. MFP order submission remains disabled by default; configure credentials separately."
log "Activate with: cd '$ROOT' && source .venv/bin/activate"
