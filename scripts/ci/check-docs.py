#!/usr/bin/env python3
# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
"""Checks the wording of the current public documentation.

  terminology  the public spelling and naming rules in docs/style.md, not over code or dated
               evidence notes
  image tags   the README and the published manual name container images by `latest`, so a
               release needs no page edit

`go test ./docs` checks links, anchors and the manual's page list. varve.io, which publishes the
manual, checks the built pages.

Usage:
    python3 scripts/ci/check-docs.py
    python3 scripts/ci/check-docs.py --self-test
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]

# --------------------------------------------------------------------------------------
# Terminology rules
# --------------------------------------------------------------------------------------
# docs/style.md is the authority; these are the mechanically checkable parts of it plus
# the stale names a rename left behind. Each rule is (id, pattern, message).
#
# Deliberately NOT mechanized: the object-vs-file rule in general. `docs/style.md` allows
# "objects -- the files stored in the bucket" as a one-time gloss and "Parquet files" is
# correct for swath's own output, so a bare /files/ ban would be all exemptions. The
# specific phrasings below are the ones that were actually wrong on a published page.

TERMINOLOGY_RULES: list[tuple[str, re.Pattern[str], str]] = [
    (
        "replay-tool-name",
        re.compile(r"swath-replay-server"),
        "the replay toolkit is `swath-replay`",
    ),
    (
        "replay-doc-path",
        re.compile(r"docs/swath-replay-server\.md"),
        "the replay guide is `docs/internals/swath-replay.md`",
    ),
    (
        "us-english",
        # `analyses` is the correct US plural of `analysis`, so only the verb forms are
        # listed; `\b` keeps `analyse` from matching inside it.
        re.compile(r"\b(?:colours?|coloured|colouring|behaviours?|modell(?:ed|ing)|"
                   r"utilisations?|organis(?:e|es|ed|ing|ation)|analys(?:e|ed|ing))\b",
                   re.IGNORECASE),
        "first-party documentation uses US English (color, behavior, modeled, utilization)",
    ),
    (
        # Two spellings are right: `Swath` for the tool or the project in running text, and
        # `swath` for the command, the binary and anything typed or read by a program
        # (docs/style.md, Names and voice). Any other casing, `SWATH` or `SwatH`, is a
        # mistake. Identifiers that merely contain the word (`SWATH_REPLAY_OPTS`,
        # `SwathException`) are not word-bounded matches. Which of the two a sentence
        # needs is a judgment this check does not make.
        "project-casing",
        re.compile(r"\b(?!swath\b|Swath\b)[Ss][Ww][Aa][Tt][Hh]\b"),
        "the project name is `Swath` in running text and `swath` for the command; no other casing",
    ),
    (
        "single-file-parquet",
        re.compile(r"single[- ]file Parquet", re.IGNORECASE),
        "`.parquet`-looking output is a legacy one-writer directory, not one physical file",
    ),
    (
        # Two shapes: a sub-cent figure, which is only ever a per-request rate, and any
        # price quoted per thousand. A run's own estimated total ("~$0.208") is evidence
        # and stays; "current provider price per 1,000 LIST requests" survives because it
        # names no figure.
        "evergreen-pricing",
        re.compile(r"\$\s?0\.00\d+|"
                   r"\$\s?\d+(?:\.\d+)?\s*(?:/|per\s+|for\s+every\s+)\s*1[,.]?(?:000|k)\b",
                   re.IGNORECASE),
        "quote the provider's current LIST rate as an input, not a hard-coded price",
    ),
    (
        # Only phrasings that are unambiguously about bucket contents. A bare /files/ rule
        # would fail correct sentences such as "list files in the output directory" and
        # "query the Parquet files", so those are left to review rather than to a regex.
        "objects-not-files",
        re.compile(r"\b(?:S3|bucket|object[- ]store)\s+files\b|"
                   r"\bfiles\s+in\s+(?:the\s+|a\s+|your\s+)?bucket\b", re.IGNORECASE),
        "S3 technical claims say object and key, not file",
    ),
]

# Files the terminology rules apply to. Globs are relative to the repository root.
TERMINOLOGY_INCLUDE = [
    "README.md",
    "CONTRIBUTING.md",
    "CODE_OF_CONDUCT.md",
    "SECURITY.md",
    "ROADMAP.md",
    "RELEASING.md",
    "CHANGELOG.md",
    "docs/**/*.md",
    # Not documentation, but these render the public trace report: a British spelling
    # here becomes one on varve.io at the next regeneration.
    "tools/explainer/README.md",
    "tools/explainer/src/swath_explainer/templates/*.html",
]

# Dated raw evidence, per docs/style.md's ownership table. An investigation note records
# what was written at the time, including project casing that has since changed; editing
# it would falsify the record rather than fix a public page.
TERMINOLOGY_EXCLUDE = [
    "docs/ops/dev/field-investigations.md",
]

# Specific, justified exemptions: (path suffix, rule id, matched text, why).
# Keep this list short. An entry here is a claim that the match is correct writing, not
# a way to silence a finding.
TERMINOLOGY_ALLOW: list[tuple[str, str, str, str]] = []

# --------------------------------------------------------------------------------------
# Image tags
# --------------------------------------------------------------------------------------
# A version tag in an example goes stale with the next release. A page that pins a run uses the
# image ID or digest it resolved, as the container guide does.
IMAGE_TAG = re.compile(r"ghcr\.io/varveio/swath(?:-replay)?:([\w.\-]+)")


def terminology(rel: str, text: str) -> list[str]:
    allowed = {(suffix, rule, match) for suffix, rule, match, _ in TERMINOLOGY_ALLOW}
    return [f"{rel}:{lineno}: {rule}: {m.group(0)!r} -- {message}"
            for lineno, line in enumerate(text.splitlines(), 1)
            for rule, pattern, message in TERMINOLOGY_RULES
            for m in pattern.finditer(line)
            if not any(rel.endswith(s) and r == rule and t == m.group(0) for s, r, t in allowed)]


def image_tags(rel: str, text: str) -> list[str]:
    return [f"{rel}:{lineno}: image tag {m.group(1)!r} names a release; use :latest"
            for lineno, line in enumerate(text.splitlines(), 1)
            for m in IMAGE_TAG.finditer(line) if m.group(1) != "latest"]


def published(repo: Path) -> list[Path]:
    """The README and the manual's pages (docs/manual-pages.tsv)."""
    rows = [row.split("\t") for row in (repo / "docs/manual-pages.tsv").read_text(encoding="utf-8").splitlines()
            if row and not row.startswith("#")]
    return [repo / "README.md"] + [repo / "docs" / row[4] for row in rows if row[2] == "published"]


def check(repo: Path) -> tuple[int, list[str]]:
    excluded = {repo / p for p in TERMINOLOGY_EXCLUDE}
    files = {path for pattern in TERMINOLOGY_INCLUDE for path in repo.glob(pattern)
             if path.is_file()} - excluded
    failures = []
    for path in sorted(files):
        failures += terminology(path.relative_to(repo).as_posix(), path.read_text(encoding="utf-8"))
    for path in published(repo):
        failures += image_tags(path.relative_to(repo).as_posix(), path.read_text(encoding="utf-8"))
    return len(files), failures


def self_test() -> None:
    """Each rule reports a line that breaks it and passes the correct wording."""
    bad = {
        "replay-tool-name": "run swath-replay-server",
        "replay-doc-path": "see docs/swath-replay-server.md",
        "us-english": "the behaviour of a run",
        "project-casing": "SWATH lists a bucket",
        "single-file-parquet": "a single-file Parquet output",
        "evergreen-pricing": "$0.005 per 1,000 requests",
        "objects-not-files": "files in the bucket",
    }
    assert set(bad) == {rule for rule, _, _ in TERMINOLOGY_RULES}, "a rule has no example"
    for rule, line in bad.items():
        assert any(f": {rule}: " in f for f in terminology("page.md", "ok\n" + line)), rule
    assert not terminology("page.md", "Swath runs `swath list`; the analyses cover objects.")
    assert image_tags("page.md", "docker pull ghcr.io/varveio/swath:0.6.0")
    assert not image_tags("page.md", "docker pull ghcr.io/varveio/swath:latest")
    assert len(published(REPO)) > 1, "no published pages in docs/manual-pages.tsv"
    print("self-test passed")


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        return 0
    if sys.argv[1:]:
        print(__doc__, file=sys.stderr)
        return 2
    count, failures = check(REPO)
    for line in failures:
        print(line)
    print(f"{len(failures)} failure(s) in {count} file(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
