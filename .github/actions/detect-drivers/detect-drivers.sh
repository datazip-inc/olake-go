#!/bin/bash
set -euo pipefail

known=$(make -s print.drivers)

if [ "$GITHUB_EVENT_NAME" = merge_group ]; then
  # A merge queue entry has no PR to list: diff its commit against its parent instead.
  changed=$(git diff --name-only --no-renames "$MERGE_GROUP_BASE_SHA" "$GITHUB_SHA")
elif [ "$GITHUB_EVENT_NAME" != "pull_request" ] || [ "$GITHUB_BASE_REF" = master ]; then
  selected="$known"
else
  changed=$(gh api --paginate \
    "repos/$GITHUB_REPOSITORY/pulls/$PR_NUMBER/files" \
    --jq '.[].filename')
fi

if [ -z "${selected:-}" ]; then
  selected=""
  for file in $changed; do
    case "$file" in
      drivers/*/*|tests/*/*) d=${file#*/}; d=${d%%/*} ;;
      *) d="" ;;
    esac
    case " $known " in *" $d "*) selected="$selected $d"; continue ;; esac
    selected="$known"
    break
  done
fi

drivers=$(printf '%s\n' $selected | sort -u | jq -Rc '[., inputs] | map(select(. != ""))')
echo "drivers=$drivers" >> "$GITHUB_OUTPUT"
echo "Affected drivers: $drivers"
