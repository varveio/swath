#!/usr/bin/env bash
# Prove that a release job is testing the tag commit itself, that it belongs to main, and that the
# module at that commit is what an outside project gets: its go.mod carries no replace, and the
# repository is one module, so the one tag vX.Y.Z versions every package in it (reader/ and
# objfile/ included).
#
# A go.mod below the root whose module path is under the root's (github.com/varveio/swath/...)
# would be a nested module: Go versions one only by tags of its own (DIR/vX.Y.Z), so the release
# tag would not cover its packages. The release refuses it. A module outside that path (the
# acceptance suite's varve.io/swath-acceptance, a test-only module the product does not import) is
# not part of what an outside project resolves, and is skipped.
set -euo pipefail

usage() {
  echo "usage: $0 --self-test | modules <commit>" >&2
  echo "       $0 kind <tag> | remote-tag <tag> <built-commit>" >&2
  echo "       $0 <expected-sha> <main-ref> <ref-prefix> <vX.Y.Z>" >&2
  exit 2
}

tag_kind() {
  local number='(0|[1-9][0-9]*)'
  local core="^v$number\.$number\.$number"
  if [[ $1 =~ $core$ ]]; then
    echo final
  elif [[ $1 =~ $core-rc\.[1-9][0-9]*$ ]]; then
    echo rc
  else
    echo "invalid release tag: $1" >&2
    return 1
  fi
}

# Fetch by full ref so a deleted tag fails even when a local copy still exists.
verify_remote_tag() {
  local tag=$1 built=$2 tagged
  git fetch --no-tags origin "refs/tags/$tag" || return 1
  tagged=$(git rev-parse --verify 'FETCH_HEAD^{commit}') || return 1
  [[ $tagged == "$built" ]] || {
    echo "origin tag $tag resolves to $tagged, expected built commit $built" >&2
    return 1
  }
}

# The module path that the go.mod $2 at commit $1 declares.
module_path() {
  git show "$1:$2" | awk '$1 == "module" { print $2; exit }'
}

# The nested modules at commit $1, one per line as DIR PATH: each go.mod below the root whose
# module path is under the root module's path.
nested_modules() {
  local commit=$1 root gomod path
  root=$(module_path "$commit" go.mod) || return 1
  [[ -n $root ]] || {
    echo "go.mod at $commit declares no module" >&2
    return 1
  }
  while read -r gomod; do
    [[ -n $gomod ]] || continue
    path=$(module_path "$commit" "$gomod") || return 1
    [[ -n $path ]] || {
      echo "$gomod at $commit declares no module" >&2
      return 1
    }
    if [[ $path == "$root"/* ]]; then
      echo "${gomod%/go.mod} $path"
    fi
  done < <(git ls-tree -r --name-only "$commit" | grep -E '/go\.mod$' || true)
}

# The module at commit $1 as an outside project resolves it: no replace directive (Go ignores one
# outside the main module, and `go install module@version` refuses a module that has one), and no
# nested module under the root's path.
modules() {
  local commit gomod nested
  commit=$(git rev-parse --verify "$1^{commit}") || return 1
  gomod=$(git show "$commit:go.mod") || return 1
  if awk '$1 == "replace" { found = 1 } END { exit !found }' <<<"$gomod"; then
    echo "go.mod at $commit has a replace directive; a released module carries none" >&2
    return 1
  fi
  nested=$(nested_modules "$commit") || return 1
  if [[ -n $nested ]]; then
    echo "nested module at $commit: $(tr '\n' ' ' <<<"$nested"); the release tag versions the root module only" >&2
    return 1
  fi
  echo "release module verified at $commit"
}

verify() {
  local expected=$1 main_ref=$2 prefix=$3 version=$4 head tagged
  head=$(git rev-parse --verify 'HEAD^{commit}')
  expected=$(git rev-parse --verify "${expected}^{commit}")
  [[ $head == "$expected" ]] || {
    echo "checkout HEAD $head does not equal event SHA $expected" >&2
    return 1
  }
  tagged=$(git rev-parse --verify "${prefix}${version}^{commit}")
  [[ $tagged == "$expected" ]] || {
    echo "tag $version resolves to $tagged, not event SHA $expected" >&2
    return 1
  }
  git rev-parse --verify "${main_ref}^{commit}" >/dev/null || return 1
  git merge-base --is-ancestor "$expected" "$main_ref" || {
    echo "tag commit $expected is not an ancestor of $main_ref" >&2
    return 1
  }
  # Every failure returns explicitly: the self-test runs this where errexit is off.
  modules "$expected" || return 1
  echo "release source verified: $version -> $expected; ancestor of $main_ref"
}

# Commits, in scratch repository $1, a root go.mod followed by the text $2.
commit_root() {
  printf 'module example.com/m\n%s' "${2:-}" > "$1/go.mod"
  git -C "$1" commit -q -am "root go.mod"
}

# Fails the self-test unless verify, run in scratch repository $1 on the arguments after $2,
# fails with an error that contains $2.
refuses() {
  local scratch=$1 want=$2 err
  shift 2
  if err=$(cd "$scratch" && verify "$@" 2>&1 >/dev/null); then
    echo "self-test failed: verify $* was accepted, want a refusal containing '$want'" >&2
    exit 1
  fi
  [[ $err == *"$want"* ]] || {
    echo "self-test failed: verify $* refused with '$err', want '$want'" >&2
    exit 1
  }
}

self_test() {
  local scratch release tag tag_object
  [[ $(tag_kind v0.10.2) == final ]] || { echo 'expected final for v0.10.2' >&2; exit 1; }
  [[ $(tag_kind v1.2.3-rc.12) == rc ]] || { echo 'expected rc for v1.2.3-rc.12' >&2; exit 1; }
  for tag in 1.2.3 v1.2 v01.2.3 v1.2.3-beta.1 v1.2.3-rc.0 v1.2.3-rc.01 v1.2.3-rc.1x v1.2.3+build; do
    if tag_kind "$tag" >/dev/null 2>&1; then
      echo "invalid release tag accepted: $tag" >&2
      exit 1
    fi
  done
  scratch=$(mktemp -d)
  SELF_TEST_SCRATCH=$scratch
  trap 'rm -rf -- "${SELF_TEST_SCRATCH:?}"' EXIT
  git -C "$scratch" init -q -b main
  git -C "$scratch" config user.name test
  git -C "$scratch" config user.email test@example.invalid
  mkdir -p "$scratch/lib" "$scratch/suite"
  echo 'package lib' > "$scratch/lib/lib.go"
  # A module outside the root's path (its path shares the root's as a string prefix only): skipped.
  echo 'module example.com/m-suite' > "$scratch/suite/go.mod"
  echo 'module example.com/m' > "$scratch/go.mod"
  git -C "$scratch" add go.mod lib/lib.go suite/go.mod
  git -C "$scratch" commit -q -m base

  # A release: one tag for the module, packages below the root included.
  commit_root "$scratch" $'\n// release\n'
  release=$(git -C "$scratch" rev-parse HEAD)
  git -C "$scratch" tag -a v1.2.3 -m v1.2.3
  git -C "$scratch" commit -q --allow-empty -m snapshot
  git -C "$scratch" checkout -q --detach "$release"
  (cd "$scratch" && verify "$release" refs/heads/main refs/tags/ v1.2.3) >/dev/null
  refuses "$scratch" "does not equal event SHA" HEAD^ refs/heads/main refs/tags/ v1.2.3

  # Each on a branch of its own, so that only the named defect can refuse it.
  git -C "$scratch" checkout -q -b nested "$release"
  echo 'module example.com/m/lib' > "$scratch/lib/go.mod"
  git -C "$scratch" add lib/go.mod
  git -C "$scratch" commit -q -m "a nested module under the root's path"
  git -C "$scratch" tag -a v1.2.8 -m v1.2.8
  refuses "$scratch" "nested module" HEAD refs/heads/nested refs/tags/ v1.2.8

  # A change to the module outside the root's path does not refuse a release.
  git -C "$scratch" checkout -q -b suite-changed "$release"
  echo '// changed' >> "$scratch/suite/go.mod"
  git -C "$scratch" commit -q -am "suite changed"
  git -C "$scratch" tag -a v1.2.9 -m v1.2.9
  (cd "$scratch" && verify HEAD refs/heads/suite-changed refs/tags/ v1.2.9) >/dev/null

  git -C "$scratch" checkout -q -b replaced "$release"
  commit_root "$scratch" $'\nreplace example.com/x => ./lib\n'
  git -C "$scratch" tag -a v1.2.5 -m v1.2.5
  refuses "$scratch" "has a replace directive" HEAD refs/heads/replaced refs/tags/ v1.2.5

  git -C "$scratch" checkout -q -b mistagged "$release"
  git -C "$scratch" commit -q --allow-empty -m "after the tag"
  refuses "$scratch" "tag v1.2.3 resolves to" HEAD refs/heads/mistagged refs/tags/ v1.2.3

  git -C "$scratch" branch unrelated "$release^"
  git -C "$scratch" checkout -q unrelated
  git -C "$scratch" commit -q --allow-empty -m unrelated
  git -C "$scratch" checkout -q --detach "$release"
  refuses "$scratch" "is not an ancestor of refs/heads/unrelated" "$release" refs/heads/unrelated refs/tags/ v1.2.3

  git clone -q -b main "$scratch" "$scratch/client"
  (cd "$scratch/client" && verify_remote_tag v1.2.3 "$release")
  # The annotated tag's object ID is distinct from the commit the job built.
  tag_object=$(git -C "$scratch" rev-parse --verify 'v1.2.3^{tag}')
  if (cd "$scratch/client" && verify_remote_tag v1.2.3 "$tag_object"); then
    echo "annotated tag object accepted as built commit" >&2; exit 1
  fi
  git -C "$scratch" tag -f v1.2.3 main
  (cd "$scratch/client" && verify_remote_tag v1.2.3 "$(git rev-parse HEAD)")
  if (cd "$scratch/client" && verify_remote_tag v1.2.3 "$release"); then
    echo "moved remote tag accepted" >&2; exit 1
  fi
  git -C "$scratch" tag -d v1.2.3
  if (cd "$scratch/client" && verify_remote_tag v1.2.3 "$release"); then
    echo "deleted remote tag accepted" >&2; exit 1
  fi
  echo "release source self-test passed"
}

case ${1:-} in
  kind)
    [[ $# -eq 2 ]] || usage
    tag_kind "$2"
    ;;
  remote-tag)
    [[ $# -eq 3 ]] || usage
    verify_remote_tag "$2" "$3"
    ;;
  --self-test)
    [[ $# -eq 1 ]] || usage
    self_test
    ;;
  modules)
    [[ $# -eq 2 ]] || usage
    modules "$2"
    ;;
  *)
    [[ $# -eq 4 ]] || usage
    verify "$@"
    ;;
esac
