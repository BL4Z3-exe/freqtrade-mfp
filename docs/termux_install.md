# Android / Termux installation

## Supported route

Run Freqtrade in **Ubuntu 24.04 or 26.04 ARM64 inside Termux using proot-distro**. Do not install the full Freqtrade dependency stack directly into Termux Python: scientific dependencies include native extensions and expect a conventional Linux userspace.

This route targets 64-bit ARM Android devices and does not require root. The installer uses the Ubuntu-provided Python (3.12+).

## 1. One-command bootstrap from Termux

Install a current Termux build (preferably from F-Droid or the official GitHub releases). In the Termux app, run:

~~~bash
pkg update -y && pkg install -y curl
curl -fsSL https://raw.githubusercontent.com/BL4Z3-exe/freqtrade-mfp/gitpro-mfp/scripts/bootstrap_termux.sh -o bootstrap_gitpro.sh
bash bootstrap_gitpro.sh
~~~

The bootstrap installs proot-distro, creates Ubuntu if needed, clones/updates the GitPro branch, then runs the Ubuntu ARM64 installer. The full install can take a while.

## 2. Start Freqtrade later

From Termux:

~~~bash
proot-distro login ubuntu
cd ~/freqtrade-mfp
source .venv/bin/activate
freqtrade --version
python -c "from freqtrade.exchange import Mfp; print(Mfp.__name__)"
~~~

## 3. Configure safely

- Read [the MFP integration guide](mfp-integration.md) before configuring the exchange.
- Start with Freqtrade dry-run and select the MFP exchange.
- Keep mfp_allow_order_submission false or unset.
- Never put API keys in shell commands, screenshots, Git, or this document.
- Do not run live-order lifecycle scripts as an installation test.
- The installer does not create credentials, enable order submission, or submit orders.

## Validation scope

The repository's `Termux ARM64 installation` GitHub Actions workflow runs the Ubuntu ARM64 installer on a hosted ARM64 Linux runner. This checks the ARM64 Ubuntu/proot installation path, but it is not a test on a physical Android device or inside the Termux app. A physical-device validation must run the bootstrap commands above on an actual ARM64 Android device and confirm the final `freqtrade --version` and MFP exchange import. Do not report the hosted runner result as an Android-device pass.

## Notes and limitations

- This is a Linux userspace under proot, not native Android Python support.
- Android may suspend Termux in the background. Exempt Termux from battery optimization, but do not assume a phone is a reliable 24/7 trading host.
- Installation can take a long time and requires substantial free storage and RAM.
- If a dependency has no compatible ARM64 wheel and cannot build in Ubuntu, installation stops rather than silently skipping it.
- This installation path does not prove trading readiness. MFP authenticated account behavior, market data, order lifecycle, and recovery still require separate validation.
