# Verify a release download

<a id="verify-the-download"></a>

Check the archive before installing Swath on a shared or production machine. The checksum identifies the downloaded bytes, the signature identifies the publisher of the checksums, and the build attestation identifies the workflow that built the archive. Stop if any check fails.

## Before you begin

Use one empty directory and keep the same archive throughout. The checksum tools come with Linux, macOS and Windows. For the signature, install [cosign](https://docs.sigstore.dev/). For the attestation, sign in to the [GitHub CLI](https://cli.github.com/) using `gh auth login`. Attestation verification without a login exits 4.

<a id="download"></a>

## 1. Download the archive and its verification files

Choose your [0.4.0 archive](../install.md#install-a-release). Save [SHA256SUMS](https://github.com/varveio/swath/releases/download/v0.4.0/SHA256SUMS) and [its signature bundle](https://github.com/varveio/swath/releases/download/v0.4.0/SHA256SUMS.sigstore.json) from the same release beside it. A failed download means you must fetch that file again before continuing.

On Linux or macOS, substitute your archive’s filename in the first command. The example uses Linux x86-64.

<!-- unix-download:begin -->
```bash
curl -fLO https://github.com/varveio/swath/releases/download/v0.4.0/swath-0.4.0-linux-amd64.tar.gz &&
curl -fLO https://github.com/varveio/swath/releases/download/v0.4.0/SHA256SUMS &&
curl -fLO https://github.com/varveio/swath/releases/download/v0.4.0/SHA256SUMS.sigstore.json
```
<!-- unix-download:end -->

On Windows you can download all three in PowerShell. Stop at the first error.

<!-- windows-download:begin -->
```powershell
$Url = "https://github.com/varveio/swath/releases/download/v0.4.0"
$Archive = "swath-0.4.0-windows-amd64.zip"
foreach ($File in $Archive, "SHA256SUMS", "SHA256SUMS.sigstore.json") {
  curl.exe -fsSLO "$Url/$File"
  if ($LASTEXITCODE -ne 0) {
    if ($File -eq $Archive) { throw "download failed: $Archive" }
    throw "download failed"
  }
}
```
<!-- windows-download:end -->

The 0.4.0 archive contains the lister, replay server and license notices. The release also offers an [SPDX software bill of materials](https://github.com/varveio/swath/releases/download/v0.4.0/swath-0.4.0.spdx.json) and its signature bundle. Starting with 0.5.0 the lister and tools archives share one checksum list and one release-wide SBOM. Use the tools archive’s name for the same signature, digest and provenance checks.

<a id="checksum"></a>

## 2. Check the digest for your archive

On Linux or macOS, set `archive` to the exact filename you downloaded. This example checks the Linux x86-64 archive. The first check requires exactly one row for that filename. The second reads the file and prints its name and `OK` if its bytes match.

<!-- example: checksum-unix -->
```bash
archive=swath-0.4.0-linux-amd64.tar.gz
checksum=$(awk -v file="$archive" '$2 == file {print; n++} END {if (n != 1) exit 1}' SHA256SUMS) &&
if [ "$(uname -s)" = Linux ]; then
  printf '%s\n' "$checksum" | sha256sum --check
else
  printf '%s\n' "$checksum" | shasum -a 256 --check
fi
```

In PowerShell, compare the hash and full filename against a single checksum row.

<!-- example: checksum-windows -->
```powershell
$Archive = "swath-0.4.0-windows-amd64.zip"
$Hash = (Get-FileHash $Archive -Algorithm SHA256 -ErrorAction Stop).Hash
$Rows = @(Get-Content SHA256SUMS | Where-Object { $_.EndsWith("  $Archive") })
if ($Rows.Count -ne 1 -or $Rows[0] -ne "$Hash  $Archive") {
  throw "checksum mismatch: do not use $Archive"
}
"OK"
```

<a id="signature"></a>

## 3. Verify who signed the checksum list

Run the following command in bash or PowerShell. It checks the Sigstore bundle against the exact release workflow, tag and GitHub Actions issuer. Look for `Verified OK`.

<!-- release-signature:begin -->
```sh
cosign verify-blob --bundle SHA256SUMS.sigstore.json --certificate-identity https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/v0.4.0 --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS
```
<!-- release-signature:end -->

<a id="build-attestation"></a>

## 4. Verify which workflow built the archive

Use the filename from step 2. In bash, `$archive` holds it. PowerShell variable names are case-insensitive, so the same command uses `$Archive` from the Windows step.

<!-- release-attestation:begin -->
```sh
gh attestation verify "$archive" --repo varveio/swath --cert-identity https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/v0.4.0
```
<!-- release-attestation:end -->

## Check it worked

Proceed only when the archive’s digest matched, cosign verified the signature on that same checksum list, and GitHub verified the attestation for that archive and tag. If a check fails, leave the archive uninstalled and download the files again from the selected release.

<a id="install-the-checked-archive"></a>

## Next

Extract the archive you just checked. [Install it on Linux](../install.md#linux), [macOS](../install.md#macos) or [Windows](../install.md#windows), then check the installed version.
