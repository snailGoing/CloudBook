#!/usr/bin/env bash
set -euo pipefail
shopt -s nocasematch

repository_root="$(git rev-parse --show-toplevel)"
cd "$repository_root"

legacy_ascii="$(printf '\161\151\155\141\157')"
legacy_cn="$(printf '\344\270\203\347\214\253')"
expected_module="github.com/snailGoing/CloudBook"
expected_name="snailGoing"
expected_email="snailGoing@users.noreply.github.com"
failed=0

while IFS= read -r commit; do
  if matches="$(git grep -I -n -i -e "$legacy_ascii" -e "$legacy_cn" "$commit" -- .)"; then
    printf 'legacy repository identity in commit %s:\n%s\n' "$commit" "$matches" >&2
    failed=1
    break
  fi
done < <(git rev-list --all)

while IFS= read -r identity; do
  if [[ "$identity" == *"$legacy_ascii"* || "$identity" == *"$legacy_cn"* ]]; then
    printf 'legacy Git identity: %s\n' "$identity" >&2
    failed=1
    break
  fi
done < <(git log --all --format='%an%n%ae%n%cn%n%ce')

while IFS= read -r remote; do
  if [[ "$remote" == *"$legacy_ascii"* || "$remote" == *"$legacy_cn"* ]]; then
    printf 'legacy remote identity: %s\n' "$remote" >&2
    failed=1
    break
  fi
done < <(git remote -v)

module_path="$(awk '$1 == "module" { print $2; exit }' go.mod)"
if [[ "$module_path" != "$expected_module" ]]; then
  printf 'module path is %s, want %s\n' "$module_path" "$expected_module" >&2
  failed=1
fi

local_name="$(git config --local --get user.name || true)"
local_email="$(git config --local --get user.email || true)"
if [[ "$local_name" != "$expected_name" || "$local_email" != "$expected_email" ]]; then
  printf 'local Git identity is %s <%s>, want %s <%s>\n' "$local_name" "$local_email" "$expected_name" "$expected_email" >&2
  failed=1
fi

if ((failed != 0)); then
  exit 1
fi

printf 'repository identity: PASS\n'
