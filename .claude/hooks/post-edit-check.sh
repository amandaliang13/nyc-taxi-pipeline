#!/usr/bin/env bash
# PostToolUse(Edit|Write): check the file that was just changed.
#   *.py                    -> uv run ruff check <file>
#   dbt/**/*.sql|yml|yaml   -> dbt parse, with the main checkout's .env
# On failure, exit 2 so Claude sees the output (the edit has already happened).
#
# .env is not in git, so a worktree has none. The main checkout is found through
# `git rev-parse --git-common-dir`, which points at the main checkout's .git
# from every worktree. dbt_packages/ is not in git either, so a checkout without
# it gets `dbt deps` once (it installs from package-lock.yml).
#
# Must run on macOS /bin/bash 3.2.

input=$(cat)
command -v jq >/dev/null 2>&1 || { echo "post-edit-check: jq is not installed, so the check was skipped." >&2; exit 1; }

file=$(jq -r '.tool_input.file_path // empty' <<<"$input")
[ -n "$file" ] && [ -f "$file" ] || exit 0
dir=$(cd "$(dirname "$file")" 2>/dev/null && pwd -P) || exit 0
file=$dir/$(basename "$file")
root=$(git -C "$dir" rev-parse --show-toplevel 2>/dev/null) || exit 0
rel=${file#"$root"/}

fail() { # fail TITLE OUTPUT
  printf '%s\n%s\n' "$1" "$(printf '%s\n' "$2" | tail -n 40)" >&2
  exit 2
}

case "$rel" in
  *.py)
    [ -f "$root/pyproject.toml" ] || exit 0
    cd "$root" || exit 0
    out=$(uv run --quiet ruff check "$file" 2>&1) || fail "ruff check failed for $rel:" "$out"
    ;;

  dbt/*/target/* | dbt/*/dbt_packages/* | dbt/*/logs/*) ;;

  dbt/*.sql | dbt/*.yml | dbt/*.yaml)
    proj=$dir
    while [ ! -f "$proj/dbt_project.yml" ] && [ "$proj" != "$root" ] && [ "$proj" != / ]; do
      proj=$(dirname "$proj")
    done
    [ -f "$proj/dbt_project.yml" ] || exit 0

    common=$(git -C "$root" rev-parse --path-format=absolute --git-common-dir 2>/dev/null) \
      || fail "post-edit-check: git rev-parse --git-common-dir failed in $root; dbt parse skipped." ""
    main=$(dirname "$common")
    envfile=$main/.env
    [ -f "$envfile" ] || fail "post-edit-check: no .env in the main checkout ($main); dbt parse skipped." ""

    # Run from the checkout root: the .env's relative DBT_PROFILES_DIR
    # (dbt/nyc_taxi) then finds this checkout's own tracked profiles.yml.
    cd "$root" || exit 0
    if [ ! -d "$proj/dbt_packages" ]; then
      out=$(uv run --quiet --env-file "$envfile" dbt --no-use-colors deps --project-dir "$proj" 2>&1) \
        || fail "dbt deps failed (needed before dbt parse) in ${proj#"$root"/}:" "$out"
    fi
    out=$(uv run --quiet --env-file "$envfile" dbt --no-use-colors parse --project-dir "$proj" 2>&1) || {
      case "$out" in
        *"Could not find profile"*)
          out="$out
(Profile setup, not this edit: no nyc_taxi profile where DBT_PROFILES_DIR from $envfile points, relative to $root.)" ;;
      esac
      fail "dbt parse failed after editing $rel:" "$out"
    }
    ;;
esac
exit 0
