# Install Swath

<a id="install"></a>

The newest published build is Swath 0.5.0, available as a standalone binary on the [releases page](https://github.com/varveio/swath/releases/tag/v0.5.0). If you used 0.3.2, both the command line and the dataset format changed in 0.4.0. [Read the migration notes](https://github.com/varveio/swath/releases/tag/v0.4.0).

## Before you begin

<a id="build-from-source"></a><a id="container-images"></a>

Choose Homebrew or a release archive. Both install the lister without a cloud account. For a container or a particular source revision, see [Run the container image](guide/run-the-container.md) or [Build Swath from source](guide/build-from-source.md).

## 1. Choose an installation method

### Homebrew

On macOS or Linux, install the fully qualified formula. This trusts that formula and installs the lister and completion files for bash, zsh and fish. The formula installs the release archive’s binary for your platform.

<!-- homebrew-install:begin -->
```sh
brew install varveio/tap/swath
```
<!-- homebrew-install:end -->

To update once the tap has a later release, run the following command.

<!-- homebrew-upgrade:begin -->
```sh
brew update && brew upgrade varveio/tap/swath
```
<!-- homebrew-upgrade:end -->

[Homebrew tap](https://github.com/varveio/homebrew-tap) · [Tap trust](https://docs.brew.sh/Tap-Trust)

Homebrew users can go straight to [Check it worked](#check-it-worked).

<a id="install-a-release"></a>

### Release archive

<a id="verify-the-download"></a><a id="download"></a><a id="checksum"></a><a id="signature"></a><a id="build-attestation"></a><a id="install-the-checked-archive"></a>

Download the archive for your machine into an empty directory. To check the publisher and build before extracting it, follow [Verify a release download](guide/verify-a-download.md). Direct downloads need no GitHub login, GitHub CLI or cosign.

<a id="platforms"></a>

| Platform | Archive |
|---|---|
| Linux, x86-64 | [`swath-0.5.0-linux-amd64.tar.gz`](https://github.com/varveio/swath/releases/download/v0.5.0/swath-0.5.0-linux-amd64.tar.gz) |
| Linux, ARM64 | [`swath-0.5.0-linux-arm64.tar.gz`](https://github.com/varveio/swath/releases/download/v0.5.0/swath-0.5.0-linux-arm64.tar.gz) |
| macOS, Intel | [`swath-0.5.0-darwin-amd64.tar.gz`](https://github.com/varveio/swath/releases/download/v0.5.0/swath-0.5.0-darwin-amd64.tar.gz) |
| macOS, Apple silicon | [`swath-0.5.0-darwin-arm64.tar.gz`](https://github.com/varveio/swath/releases/download/v0.5.0/swath-0.5.0-darwin-arm64.tar.gz) |
| Windows, x86-64 | [`swath-0.5.0-windows-amd64.zip`](https://github.com/varveio/swath/releases/download/v0.5.0/swath-0.5.0-windows-amd64.zip) |
| Windows, ARM64 | [`swath-0.5.0-windows-arm64.zip`](https://github.com/varveio/swath/releases/download/v0.5.0/swath-0.5.0-windows-arm64.zip) |

On Linux or macOS, use the filename for your platform from the table. This example downloads the Linux x86-64 archive.

<!-- unix-download:begin -->
```bash
curl -fLO https://github.com/varveio/swath/releases/download/v0.5.0/swath-0.5.0-linux-amd64.tar.gz
```
<!-- unix-download:end -->

The archive contains the lister alone. Choose the separate `swath-tools-0.5.0-OS-ARCH` archive for the [S3 checker](sources/s3check.md) or the [replay server](internals/swath-replay.md). Both archive sets include their licenses and notices. The replay server also has its own `ghcr.io/varveio/swath-replay` image. The Homebrew formula supplies neither tool, and the checker has no image.

## 2. Install the binary from your archive

Work in the download directory. These steps extract the archive and copy the lister into your personal programs directory, replacing any previous binary there.

### Linux

<!-- example: linux-install -->
```bash
arch=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
release="swath-0.5.0-linux-$arch"
tar -xzf "$release.tar.gz" &&
mkdir -p "$HOME/.local/bin" &&
install -m 755 "$release/swath" "$HOME/.local/bin/swath"
```

### macOS

<!-- example: mac-install -->
```bash
arch=$(uname -m | sed 's/x86_64/amd64/')
release="swath-0.5.0-darwin-$arch"
tar -xzf "$release.tar.gz" &&
mkdir -p "$HOME/.local/bin" &&
install -m 755 "$release/swath" "$HOME/.local/bin/swath"
```

The macOS binary is signed with an Apple Developer ID and notarized. The first run of a browser download needs network access while macOS checks it with Apple.

### Windows

On Windows on ARM, choose the ARM64 archive and use its directory name. In PowerShell, stop on any extraction or copy error.

<!-- windows-install:begin -->
```powershell
$ErrorActionPreference = "Stop"
$Release = "swath-0.5.0-windows-amd64"
$Bin = Join-Path $env:LOCALAPPDATA "Programs/swath"
Expand-Archive "$Release.zip" -DestinationPath . -Force
New-Item -ItemType Directory -Force $Bin | Out-Null
Copy-Item "$Release/swath.exe" $Bin -Force
```
<!-- windows-install:end -->

For a command-line download, Windows 10 version 1803 and later and Windows 11 include `curl.exe`. Use its full executable name in Windows PowerShell, where `curl` aliases `Invoke-WebRequest`. Stop after a nonzero download status (`download failed: $Archive` in the [PowerShell download recipe](guide/verify-a-download.md#download)).

## 3. Put the installed binary on your path

On Linux and macOS run the following line in your shell and add it to your startup file. Use `~/.bashrc` for interactive bash on Linux, `~/.bash_profile` for a macOS bash login shell, or `~/.zshrc` for zsh.

<!-- example: path -->
```sh
export PATH="$HOME/.local/bin:$PATH"
```

On Windows add `%LOCALAPPDATA%\Programs\swath` to your user Path in **Edit environment variables for your account**, then open a new terminal.

## Check it worked

Use `command -v swath` on Linux or macOS, or `Get-Command swath` in PowerShell, to check which installation your shell found. The release prints its version, full commit and website. For 0.5.0, check for these lines.

<!-- example: installed-version -->
```console
$ swath --version
swath 0.5.0 (21f6da03c83031838a4c3ab2a21a1d5280a226d4)
https://varve.io/swath
```

Check that both values match. Each run report records the version and revision under `build`.

<a id="shell-completion"></a>

## Next

- [Save your first inventory](first-inventory.md) in a directory on your machine.
- [Load shell completions](commands/swath-completion.md#examples).
