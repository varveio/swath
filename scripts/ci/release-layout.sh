#!/usr/bin/env bash
# Requires Bash 4+ for associative arrays.
# Shared by release-assets.sh and notices.sh: one command belongs to exactly one archive set.
ARCHIVE_SETS=(swath swath-tools)
declare -A ARCHIVE_COMMANDS=(
  [swath]="swath"
  [swath-tools]="swath-s3check swath-replay"
)
NOTICES=THIRD_PARTY_NOTICES

COMMANDS=()
for archive_set in "${ARCHIVE_SETS[@]}"; do
  read -r -a archive_commands <<< "${ARCHIVE_COMMANDS[$archive_set]}"
  COMMANDS+=("${archive_commands[@]}")
done
unset archive_set archive_commands
