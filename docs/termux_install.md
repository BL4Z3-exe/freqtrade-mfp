# Android / Termux installation

## Supported route

Run Freqtrade in **Ubuntu 24.04 ARM64 inside Termux using proot-distro**. Do not install the full Freqtrade dependency stack directly into Termux Python: scientific dependencies include native extensions and expect a conventional Linux userspace.

This route targets 64-bit ARM Android devices and does not require root.

## 1. Prepare Termux

Install a current Termux build (preferably from F-Droid or the official GitHub releases), then run:

~~~bash
pkg update -y && pkg upgrade -y
pkg install -y proot-distro git
proot-distro install ubuntu
proot-distro login ubuntu
~~~

## 2. Install GitPro Freqtrade + MFP

Inside the Ubuntu shell:

~~~bash
apt-get update && apt-get install -y git curl
git clone --branch gitpro-mfp --single-branch https://github.com/BL4Z3-exe/freqtrade-mfp.git
cd freqtrade-mfp
bash scripts/install_termux_ubuntu.sh
~~~

The installer checks Ubuntu 24.04 ARM64, installs native prerequisites, creates a Python 3.12 virtual environment, installs pinned requirements, installs Freqtrade, and verifies that the MFP exchange class imports.

## 3. Start a shell later

From Termux:

~~~bash
proot-distro login ubuntu
cd ~/freqtrade-mfp
source .venv/bin/activate
freqtrade --version
~~~

## 4. Configure safely

- Start with Freqtrade dry-run and select the MFP exchange.
- Keep mfp_allow_order_submission false or unset.
- Never put API keys in shell commands, screenshots, Git, or this document.
- Do not run live-order lifecycle scripts as an installation test.
- The installer does not create credentials, enable order submission, or submit orders.

## Notes and limitations

- This is a Linux userspace under proot, not native Android Python support.
- Android may suspend Termux in the background. Exempt Termux from battery optimization, but do not assume a phone is a reliable 24/7 trading host.
- Installation can take a long time and requires substantial free storage and RAM.
- If a dependency has no compatible ARM64 wheel and cannot build in Ubuntu, installation stops rather than silently skipping it.
- This installation path does not prove trading readiness. MFP authenticated account behavior, market data, order lifecycle, and recovery still require separate validation.
