// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package installation checks the install pages' release and build examples that
// need the checkout, the release workflow identity or the docs job's Docker engine.
package installation

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/docs/internal/manual"
	"github.com/varveio/swath/internal/buildinfo"
)

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func block(t *testing.T, page, marker string) string {
	t.Helper()
	body := read(t, docs.Path(t, page))
	lines := strings.Split(body, "\n")
	_, fences, err := manual.Markdown(body)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fences {
		if f.Marker == marker || (f.Line > 1 && lines[f.Line-2] == "<!-- "+marker+":begin -->") {
			return f.Body
		}
	}
	t.Fatalf("%s missing from %s", marker, page)
	return ""
}

func run(t *testing.T, dir string, env []string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Dir = dir
	home := t.TempDir()
	cmd.Env = append(cmd.Environ(),
		"PATH="+filepath.Join(runtime.GOROOT(), "bin")+string(os.PathListSeparator)+os.Getenv("PATH"),
		"HOME="+home, "USERPROFILE="+home, "TMPDIR="+home, "TEMP="+home, "TMP="+home,
		"LC_ALL=C", "TZ=UTC", "GOTOOLCHAIN=local", "GOTELEMETRY=off", "GIT_TERMINAL_PROMPT=0",
	)
	cmd.Env = append(cmd.Env, env...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	b, err := cmd.Output()
	if err != nil || stderr.Len() != 0 {
		t.Fatalf("%s: %v\nstdout: %s\nstderr: %s", args[0], err, b, stderr.String())
	}
	return string(b)
}

// The pages download the latest release, so they name no version. A signature
// must still come from the release workflow run for a final release tag.
const (
	latest          = "https://github.com/varveio/swath/releases/latest/download"
	latestImage     = "ghcr.io/varveio/swath:latest"
	releaseIdentity = `^https://github\.com/varveio/swath/\.github/workflows/release\.yml@refs/tags/v[0-9]+\.[0-9]+\.[0-9]+$`
)

func TestDocsReleaseVerification(t *testing.T) {
	repo := filepath.Dir(docs.Path(t, "."))
	identity := regexp.MustCompile(releaseIdentity)
	for name, want := range map[string]bool{
		"https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/v0.6.0":      true,
		"https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/v12.3.45":    true,
		"https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/v0.6.0-rc.1": false,
		"https://github.com/varveio/swath/.github/workflows/release.yml@refs/heads/main":       false,
		"https://github.com/varveio/swath/.github/workflows/ci.yml@refs/tags/v0.6.0":           false,
		"https://github.com/varveio/swathx/.github/workflows/release.yml@refs/tags/v0.6.0":     false,
		"https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/v0.6.0/x":    false,
	} {
		if identity.MatchString(name) != want {
			t.Fatalf("release identity %s: want match %v", name, want)
		}
	}
	// Expand the release maintainer's tested commands with the latest-release identity.
	// Flatten shell continuations so the same command also works in PowerShell.
	recipe := strings.ReplaceAll(read(t, filepath.Join(repo, "RELEASING.md")), " \\\n  ", " ")
	for _, line := range []string{`IDENTITY="https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/${TAG}"`, "ISSUER=https://token.actions.githubusercontent.com"} {
		if !strings.Contains(recipe, "\n"+line+"\n") {
			t.Fatalf("release recipe no longer defines %s", line)
		}
	}
	_, upgrade, ok := strings.Cut(recipe, "brew update && brew upgrade ")
	formula, _, hasCheck := strings.Cut(upgrade, " && swath --version   # brew install the first time")
	if !ok || !hasCheck || block(t, "install.md", "homebrew-install") != "brew install "+formula+"\n" {
		t.Fatal("Homebrew install must select the release tap's lister formula")
	}

	if got, want := block(t, "install.md", "homebrew-upgrade"), "brew update && brew upgrade "+formula+"\n"; got != want {
		t.Fatalf("Homebrew upgrade: want %q, got %q", want, got)
	}

	const page = "guide/verify-a-download.md"
	const archive = "swath_linux_amd64.tar.gz"
	quoted := "'" + releaseIdentity + "'"
	// The recipe's checksum-list attestation stands in for the archive's.
	for marker, tc := range map[string]struct{ prefix, flag, regex, subject string }{
		"release-signature":   {"cosign verify-blob ", "--certificate-identity", "--certificate-identity-regexp", ""},
		"release-attestation": {"gh attestation verify SHA256SUMS ", "--cert-identity", "--cert-identity-regex", " SHA256SUMS "},
	} {
		_, tail, ok := strings.Cut(recipe, "\n"+tc.prefix)
		if !ok {
			t.Fatalf("missing release recipe %q", tc.prefix)
		}
		line, _, _ := strings.Cut(tail, "\n")
		want := strings.NewReplacer(tc.flag+` "$IDENTITY"`, tc.regex+" "+quoted, `"$ISSUER"`, "https://token.actions.githubusercontent.com").Replace(tc.prefix+line) + "\n"
		if tc.subject != "" {
			want = strings.Replace(want, tc.subject, ` "$archive" `, 1)
		}
		if got := block(t, page, marker); got != want {
			t.Fatalf("%s: want release command\n%s\ngot\n%s", marker, want, got)
		}
	}

	url := latest
	download := "curl -fLO " + url + "/"
	for _, tc := range []struct{ page, want string }{
		{"install.md", download + archive + "\n"},
		{page, strings.Join([]string{download + archive, download + "SHA256SUMS", download + "SHA256SUMS.sigstore.json"}, " &&\n") + "\n"},
	} {
		if got := block(t, tc.page, "unix-download"); got != tc.want {
			t.Fatalf("%s download: want %q, got %q", tc.page, tc.want, got)
		}
	}

	image := latestImage
	if got, want := block(t, "guide/run-the-container.md", "container-pull"), "docker pull "+image+"\n"; got != want {
		t.Fatalf("image pull: want %q, got %q", want, got)
	}
	const readme = "../README.md"
	if got, want := block(t, readme, "homebrew-install"), "brew install "+formula+"\n"; got != want {
		t.Fatalf("README Homebrew install: want %q, got %q", want, got)
	}
	hero := strings.TrimPrefix(block(t, readme, "hero"), "swath ")
	if got, want := block(t, readme, "docker-hero"), "docker run --rm -t "+image+" "+hero; got != want {
		t.Fatalf("Docker hero command: want %q, got %q", want, got)
	}
	const clone = "git clone https://github.com/varveio/swath.git && cd swath\n" +
		"tag=$(git tag --list 'v*' --sort=-version:refname | grep -v -- -rc | head -n 1)\n" +
		"git checkout \"$tag\"\n"
	if got := block(t, "guide/build-from-source.md", "clone-release"); got != clone {
		t.Fatalf("release checkout: want %q, got %q", clone, got)
	}
	if got, want := block(t, "install.md", "installed-version"), "swath --version\n"; got != want {
		t.Fatalf("installed version: want %q, got %q", want, got)
	}
	// Check the public URL and filenames even on platforms without PowerShell.
	body := block(t, page, "windows-download")
	const winArchive = "swath_windows_amd64.zip"
	downloadFiles, ok := strings.CutPrefix(body, fmt.Sprintf("$Url = %q\n", url))
	if !ok || strings.Contains(downloadFiles, url) {
		t.Fatal("Windows download must set the release URL once in the initial $Url assignment")
	}
	if !strings.HasPrefix(downloadFiles, fmt.Sprintf("$Archive = %q\n", winArchive)) {
		t.Fatal("download does not select the offered Windows archive")
	}
	if runtime.GOOS == "windows" {
		// Serve the files over loopback HTTP so curl needs no file:// support.
		release, dir := t.TempDir(), t.TempDir()
		files := map[string]string{
			winArchive:                 "\x00\xff\r\n",
			"SHA256SUMS":               "checksum list\n",
			"SHA256SUMS.sigstore.json": "{}\n",
		}
		for name, contents := range files {
			if err := os.WriteFile(filepath.Join(release, name), []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
		}
		server := httptest.NewServer(http.FileServer(http.Dir(release)))
		defer server.Close()
		if !strings.HasPrefix(server.URL, "http://127.0.0.1:") {
			t.Fatalf("expected an IPv4 loopback server, got %s", server.URL)
		}
		// Capture native stderr separately from the recipe's terminating error.
		// Dot-source the loop so its URL and current filename are available in catch.
		const setup = `
$system32 = Join-Path $env:SystemRoot System32
$env:Path = "$system32;$env:Path"
$curl = (Get-Command curl.exe -ErrorAction Stop).Path
if ($curl -ne (Join-Path $system32 curl.exe)) { throw "expected system curl.exe, resolved '$curl'" }
try {
  . {
`
		const report = `  } 2> curl.stderr
} catch {
  [Console]::Error.WriteLine("$curl exit code $LASTEXITCODE for $Url/$File (working directory $PWD)")
  throw
} finally {
  [Console]::Error.Write([string](Get-Content -Raw curl.stderr))
}`
		script := setup + fmt.Sprintf("$Url = %q\n", server.URL) + downloadFiles + report
		run(t, dir, []string{"NO_PROXY=127.0.0.1"}, "pwsh", "-NoProfile", "-NonInteractive", "-Command", script)
		for name, contents := range files {
			if read(t, filepath.Join(dir, name)) != contents {
				t.Fatalf("wrong downloaded bytes for %s", name)
			}
		}
	}
}

// Exercise the native archive and a Local AppData directory outside the profile.
func TestDocsWindowsInstall(t *testing.T) {
	body := block(t, "install.md", "windows-install")
	if !strings.Contains(body, `$Bin = Join-Path $env:LOCALAPPDATA "Programs/swath"`+"\n") {
		t.Fatal("installed directory must match the user Path under Local AppData")
	}
	if runtime.GOOS != "windows" {
		return // Expand-Archive and Local AppData are exercised on the Windows runner.
	}
	dir := t.TempDir()
	appData := filepath.Join(dir, "redirected app data")
	env := []string{"LOCALAPPDATA=" + appData}
	// The flat archive holds swath.exe at its root, named for this runner's architecture.
	archive := "swath_windows_" + runtime.GOARCH + ".zip"
	exe := filepath.Join(dir, "swath.exe")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", exe, "./cmd/swath")
	build.Dir = filepath.Dir(docs.Path(t, "."))
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build archive fixture: %v: %s", err, out)
	}
	contents := read(t, exe)
	run(t, dir, env, "pwsh", "-NoProfile", "-Command", "$ErrorActionPreference='Stop'; Compress-Archive swath.exe "+archive)
	if err := os.Remove(exe); err != nil {
		t.Fatal(err)
	}
	run(t, dir, env, "pwsh", "-NoProfile", "-Command", body)
	if got := read(t, filepath.Join(appData, "Programs", "swath", "swath.exe")); got != contents {
		t.Fatal("installed executable differs from the archived binary")
	}
}

// Capture Docker's arguments in the shell that expands the documented mounts.
// The fixture has no credentials and never starts a container or contacts S3.
func TestDocsContainerAWSMount(t *testing.T) {
	if runtime.GOOS == "windows" {
		return // The documented mounts use Unix paths and id -u/-g.
	}
	dir := docs.ResolvedTempDir(t)
	home := filepath.Join(dir, "user home")
	const image = "fixture-image"
	env := []string{"HOME=" + home, "image=" + image}
	user := strings.TrimSpace(run(t, dir, nil, "id", "-u")) + ":" + strings.TrimSpace(run(t, dir, nil, "id", "-g"))
	args := []string{
		"run", "--rm", "--pull=never", "--user", user,
		"-v", home + "/.aws:/aws:ro", "-e", "AWS_SHARED_CREDENTIALS_FILE=/aws/credentials", "-e", "AWS_CONFIG_FILE=/aws/config",
		"-v", dir + "/out:/out", image, "list", "s3://bucket/prefix/", "-o", "/out/inventory",
	}
	body := block(t, "guide/run-the-container.md", "container-aws")
	if got, want := run(t, dir, env, "bash", "-ec", `docker() { printf '%s\n' "$@"; }`+"\n"+body), strings.Join(args, "\n")+"\n"; got != want {
		t.Fatalf("credential mount arguments: want %q, got %q", want, got)
	}
	if info, err := os.Stat(filepath.Join(dir, "out")); err != nil || !info.IsDir() {
		t.Fatalf("missing output directory: %v", err)
	}
}

// A checksum on a different archive must never stand in for the selected one.
func TestDocsMissingArchive(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		return // The Unix checksum recipe selects sha256sum on Linux and shasum on macOS.
	}
	dir := t.TempDir()
	other := []byte("different archive")
	if err := os.WriteFile(filepath.Join(dir, "other.tar.gz"), other, 0600); err != nil {
		t.Fatal(err)
	}
	row := fmt.Sprintf("%x  other.tar.gz\n", sha256.Sum256(other))
	if err := os.WriteFile(filepath.Join(dir, "SHA256SUMS"), []byte(row), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "bash", "-ec", block(t, "guide/verify-a-download.md", "checksum-unix"))
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if status, ok := err.(*exec.ExitError); !ok || status.ExitCode() != 1 || len(out) != 0 {
		t.Fatalf("missing selected row: want silent exit 1, got %v, %q", err, out)
	}
}

func TestDocsSourceBuild(t *testing.T) {
	if runtime.GOOS == "windows" {
		return // The documented build uses a POSIX shell.
	}
	repo := filepath.Dir(docs.Path(t, "."))
	dir := t.TempDir()
	// Clone HEAD locally. The recipe can write its advertised relative output
	// and the script can obtain its normal VCS stamp without dirtying a user tree.
	run(t, dir, nil, "git", "clone", "--quiet", "--shared", "--no-checkout", repo, "source")
	src := filepath.Join(dir, "source")
	run(t, src, nil, "git", "checkout", "--quiet", "--detach", "HEAD")
	rev := strings.TrimSpace(run(t, src, nil, "git", "rev-parse", "HEAD"))
	cachePaths, err := exec.CommandContext(t.Context(), "go", "env", "-json", "GOCACHE", "GOMODCACHE").Output()
	if err != nil {
		t.Fatal(err)
	}
	var caches struct{ GOCACHE, GOMODCACHE string }
	if err := json.Unmarshal(cachePaths, &caches); err != nil {
		t.Fatal(err)
	}
	env := []string{"GOWORK=off", "GOPROXY=off", "GOCACHE=" + caches.GOCACHE, "GOMODCACHE=" + caches.GOMODCACHE}
	body := block(t, "guide/build-from-source.md", "build-lister")
	if got := run(t, src, env, "sh", "-ec", body); got != "swath devel ("+rev+")\n"+buildinfo.Homepage+"\n" {
		t.Fatalf("build and version check printed %q", got)
	}

	install := block(t, "guide/build-from-source.md", "install-built")
	check := block(t, "guide/build-from-source.md", "installed-version")
	installedEnv := []string{"HOME=" + t.TempDir()}
	run(t, src, installedEnv, "sh", "-ec", install)
	if got := run(t, t.TempDir(), installedEnv, "sh", "-ec", check); got != "swath devel ("+rev+")\n"+buildinfo.Homepage+"\n" {
		t.Fatalf("installed binary version: got %q", got)
	}

	if runtime.GOOS == "linux" && os.Getenv("SWATH_REQUIRE_DOC_EXAMPLES") == "1" {
		t.Run("container", func(t *testing.T) { checkContainer(t, filepath.Join(src, "swath")) })
	}
}

// Import the just-built static executable into a disposable local image.
// There is no registry lookup. The release workflow owns the published image.
func checkContainer(t *testing.T, bin string) {
	dir := docs.ResolvedTempDir(t)
	env := []string{"TZ=UTC"}
	if err := os.MkdirAll(filepath.Join(dir, "opt/swath"), 0755); err != nil {
		t.Fatal(err)
	}
	run(t, dir, env, "cp", bin, "opt/swath/swath")
	id := strings.TrimSpace(run(t, dir, env, "bash", "-eo", "pipefail", "-c",
		`tar cf - opt | docker image import --change 'ENTRYPOINT ["/opt/swath/swath"]' --change 'USER 65532:65532' -`))
	defer run(t, dir, env, "docker", "image", "rm", id)
	const page = "guide/run-the-container.md"
	const releaseImage = latestImage
	pin := block(t, page, "container-pin")
	if strings.Count(pin, releaseImage) != 1 {
		t.Fatalf("image selection must name %s", releaseImage)
	}
	// Resolve the fixture image instead of looking up or retagging a release.
	selected := run(t, dir, env, "bash", "-ec", strings.Replace(pin, releaseImage, id, 1)+`printf '%s' "$image"`)
	if selected != id {
		t.Fatalf("image inspect selected %q, want imported digest %q", selected, id)
	}
	env = append(env, "image="+selected)
	if err := os.Mkdir(filepath.Join(dir, "media"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "media/notes.txt"), []byte("cut\n"), 0644); err != nil {
		t.Fatal(err)
	}
	// Stage through the engine: CI and a devcontainer can have distinct /tmp
	// directories even when they use a local Docker socket.
	if err := os.Mkdir(filepath.Join(dir, "out"), 0755); err != nil {
		t.Fatal(err)
	}
	holder := strings.TrimSpace(run(t, dir, env, "docker", "create",
		"-v", filepath.Join(dir, "media")+":/source", "-v", filepath.Join(dir, "out")+":/result", id, "--version"))
	defer run(t, dir, env, "docker", "rm", holder)
	run(t, dir, env, "docker", "cp", "media/notes.txt", holder+":/source/notes.txt")

	if out := run(t, dir, env, "bash", "-ec", block(t, page, "container-list")); out != "" {
		t.Fatalf("unexpected list output: %s", out)
	}
	got := run(t, dir, env, "bash", "-ec", block(t, page, "container-show"))
	run(t, dir, env, "docker", "cp", holder+":/result/media-inventory", "received")
	want := run(t, dir, env, bin, "show", "received")
	want = strings.Replace(want, "received:", "/out/media-inventory:", 1)
	if got != want || !strings.Contains(got, "/out/media-inventory: complete\n  source    /data (whole tree)\n") ||
		!strings.Contains(got, "  contents  1 entry, 4 B; keys \"notes.txt\" .. \"notes.txt\"\n  coverage  nothing unreadable; no filters; no exclusions\n") {
		t.Fatalf("container show:\n%shost show:\n%s", got, want)
	}
}
