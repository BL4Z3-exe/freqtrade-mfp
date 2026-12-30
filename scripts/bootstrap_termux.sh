#!/usr/bin/env bash
# Run this script in Termux (Android), not inside the Ubuntu proot.
set -Eeuo pipefail
if ! command -v pkg >/dev/null 2>&1; then
  printf 'ERROR: Run this from the Termux app, not Ubuntu or another terminal.\n' >&2
  exit 1
fi
pkg update -y
pkg install -y curl proot-distro
if ! proot-distro list | grep -Eq 'Installed.*ubuntu|ubuntu.*Installed'; then
  proot-distro install ubuntu
fi
proot-distro login ubuntu -- bash -lc '
set -Eeuo pipefail
apt-get update
apt-get install -y git
if [[ ! -d "$HOME/freqtrade-mfp/.git" ]]; then
  git clone --branch gitpro-mfp --single-branch https://github.com/BL4Z3-exe/freqtrade-mfp.git "$HOME/freqtrade-mfp"
else
  git -C "$HOME/freqtrade-mfp" fetch origin gitpro-mfp
  git -C "$HOME/freqtrade-mfp" checkout gitpro-mfp
  git -C "$HOME/freqtrade-mfp" pull --ff-only origin gitpro-mfp
fi
cd "$HOME/freqtrade-mfp"
bash scripts/install_termux_ubuntu.sh
'
