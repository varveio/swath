# Build Swath from source

<a id="build-from-source"></a>

Build the lister from a checkout when you need a particular commit or want to try a change before release. The build script produces a static binary with the checkout’s revision.

## Before you begin

Install Git and Go. Check the revision’s `go.mod` for its minimum and preferred toolchain. This checkout requires at least Go 1.26.3 and selects Go 1.27.4. Allow space for the module dependencies, compiler work directory and build cache.

## 1. Choose the revision

Clone the [Swath repository](https://github.com/varveio/swath) and enter its top-level directory. Check out the desired tag or commit. To build the offered release, select the tag `v0.4.0`. Start from a clean checkout if you need to reproduce a revision.

<!-- clone-release:begin -->
```sh
git clone https://github.com/varveio/swath.git && cd swath && git checkout v0.4.0
```
<!-- clone-release:end -->

## 2. Build the lister

The following command writes or replaces the executable named `swath` in the checkout. The script interprets relative output paths from the repository root. An existing directory as the output, such as `../swath` from a clone named `swath`, puts the executable inside that directory. Set `GOOS` and `GOARCH` if you want to compile for another target.

<!-- build-lister:begin -->
```sh
./build.sh -o swath
./swath --version
```
<!-- build-lister:end -->

Go uses `TMPDIR` for working files (normally `/tmp` on Linux). If a small temporary filesystem fills and the build reports `no space left on device`, choose an existing writable directory on a disk with a few GB free. Set `TMPDIR` to that directory and `GOCACHE` to a cache directory on the same disk, then repeat the build.

One tester ran the build with both directories on disk. The recorded invocation was `TMPDIR=/path/on/disk GOCACHE=/path/on/disk/.gocache ./build.sh -o swath`. It took under 4 minutes and the cache grew to about 850 MB. The machine, date, revision and starting cache contents were not recorded in the [original build note](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/install.md#build-from-source).

## 3. Install the executable

On Linux and macOS this copies the lister into your personal binary directory, replacing any previous copy there. Add that directory to your [shell’s path](../install.md#3-put-the-installed-binary-on-your-path).

<!-- example: install-built -->
```sh
mkdir -p "$HOME/.local/bin" && install -m 755 swath "$HOME/.local/bin/swath"
```

For module releases after 0.4.0, Go also supports installing `github.com/varveio/swath/cmd/swath@VERSION` with `go install`. Substitute the exact tag including its leading `v`. Build 0.4.0 from its checkout because its module replaces `reader` and `objfile` with local paths, which the versioned install refuses. [Module versioning](../../RELEASING.md#versioning)

## Check it worked

The build script reports `devel` and the full checkout commit by default, including when building a release tag yourself. Local changes add `-dirty` to the revision. Run the installed binary on the target platform and compare its version line with the one from step 2.

<!-- installed-version:begin -->
```sh
"$HOME/.local/bin/swath" --version
```
<!-- installed-version:end -->

## Next

[Save your first inventory](../first-inventory.md) with the binary you built.
