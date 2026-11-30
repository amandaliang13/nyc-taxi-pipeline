#!/usr/bin/env bash
# PreToolUse(Bash): block `docker compose up|build|create` and `--force-recreate`
# when the compose project directory is a git worktree (exit 2).
#
# compose.yaml pins `name: nyc-taxi-pipeline`, so compose from any checkout drives
# the one shared stack, and the relative bind mounts (./dags, ./logs, ./ingestion)
# resolve against that checkout. When the worktree is deleted, the running stack
# loses its DAGs (dag-processor marks them stale) and its task logs.
#
# The project directory is resolved the way compose resolves it:
#   --project-directory DIR  >  dirname of each -f FILE  >  working directory,
# where the working directory is the session cwd plus any `cd DIR` / `pushd DIR`
# earlier in the same command. When any candidate is a worktree, the hook blocks.
# Paths it can't resolve (e.g. `cd "$(...)"`) are treated as worktrees.
#
# Limits: compose calls hidden inside scripts or Makefiles aren't seen, and
# paths with spaces aren't supported (see lib/cmdline.sh).
# Must run on macOS /bin/bash 3.2: no associative arrays, no ${x,,}, no set -u.

input=$(cat)

if ! command -v jq >/dev/null 2>&1; then
  case "$input" in
    *compose*) echo "guard-compose: jq is not installed, so this compose command can't be checked. Install jq." >&2; exit 2 ;;
    *) exit 0 ;;
  esac
fi

cmd=$(jq -r '.tool_input.command // empty' <<<"$input")
session_cwd=$(jq -r '.cwd // empty' <<<"$input")
case "$cmd" in *compose*) ;; *) exit 0 ;; esac
[ -n "$session_cwd" ] || session_cwd=$PWD

# shellcheck source=lib/cmdline.sh
. "$(dirname "$0")/lib/cmdline.sh"

UNKNOWN='<unresolved>'

# abspath BASE PATH: PATH made absolute against BASE. The directory part is made
# physical (symlinks and .. resolved) when it exists. Prints $UNKNOWN when PATH
# needs shell expansion that this hook can't do.
abspath() {
  local base=$1 p=$2 parent
  case "$p" in
    '~') p=$HOME ;;
    '~/'*) p=$HOME/${p#\~/} ;;
  esac
  p=${p//'${PWD}'/$base}
  p=${p//'$PWD'/$base}
  p=${p//'${HOME}'/$HOME}
  p=${p//'$HOME'/$HOME}
  case "$p" in *'$'* | *'`'*) echo "$UNKNOWN"; return ;; esac
  case "$p" in
    /*) ;;
    *) [ "$base" = "$UNKNOWN" ] && { echo "$UNKNOWN"; return; }
       p=$base/$p ;;
  esac
  if [ -d "$p" ]; then
    (cd "$p" 2>/dev/null && pwd -P) || echo "$p"
  else
    parent=$(dirname "$p")
    if [ -d "$parent" ]; then echo "$(cd "$parent" 2>/dev/null && pwd -P)/$(basename "$p")"; else echo "$p"; fi
  fi
}

# is_worktree DIR: true when DIR is inside a linked git worktree (or unresolvable).
is_worktree() {
  local d=$1 gitdir common
  [ "$d" = "$UNKNOWN" ] && return 0
  case "$d/" in */.claude/worktrees/*) return 0 ;; esac
  while [ ! -d "$d" ] && [ "$d" != / ] && [ "$d" != . ]; do d=$(dirname "$d"); done
  gitdir=$(git -C "$d" rev-parse --absolute-git-dir 2>/dev/null) || return 1
  common=$(git -C "$d" rev-parse --path-format=absolute --git-common-dir 2>/dev/null) || return 1
  [ "$gitdir" != "$common" ]
}

eff=$session_cwd   # the shell's working directory, tracked segment by segment
blocked_dir=
blocked_what=

while IFS= read -r seg; do
  tokenize "$seg"
  n=${#TOKS[@]}
  [ "$CW" -lt "$n" ] || continue

  case "${TOKS[$CW]}" in
    cd | pushd)
      j=$((CW + 1))
      while [ "$j" -lt "$n" ]; do case "${TOKS[$j]}" in -L | -P | -e | -@) j=$((j + 1)) ;; *) break ;; esac; done
      target=${TOKS[$j]}
      if [ -z "$target" ]; then eff=$HOME
      elif [ "$target" = - ]; then eff=$UNKNOWN
      else eff=$(abspath "$eff" "$target")
      fi
      continue ;;
    docker | */docker)
      # Skip docker's own global options; the next word must be `compose`.
      k=$((CW + 1))
      while [ "$k" -lt "$n" ]; do
        case "${TOKS[$k]}" in
          --context | -c | --host | -H | --config | --log-level | -l | --tlscacert | --tlscert | --tlskey) k=$((k + 2)) ;;
          -*) k=$((k + 1)) ;;
          *) break ;;
        esac
      done
      [ "${TOKS[$k]}" = compose ] || continue
      start=$((k + 1)) ;;
    docker-compose | */docker-compose) start=$((CW + 1)) ;;
    *) continue ;;
  esac

  # Compose's global options come before the subcommand. A -f after the
  # subcommand means something else (`logs -f` = follow), so stop there.
  sub=
  pd=
  files=()
  k=$start
  while [ "$k" -lt "$n" ]; do
    t=${TOKS[$k]}
    case "$t" in
      --project-directory) k=$((k + 1)); pd=${TOKS[$k]} ;;
      --project-directory=*) pd=${t#*=} ;;
      -f | --file) k=$((k + 1)); files+=("${TOKS[$k]}") ;;
      --file=*) files+=("${t#*=}") ;;
      -f?*) files+=("${t#-f}") ;;
      -p | --project-name | --profile | --env-file | --ansi | --progress | --parallel) k=$((k + 1)) ;;
      -*) ;;
      *) sub=$t; break ;;
    esac
    k=$((k + 1))
  done

  force=0
  k=$start
  while [ "$k" -lt "$n" ]; do
    [ "${TOKS[$k]}" = --force-recreate ] && force=1
    k=$((k + 1))
  done

  case "$sub" in
    up | build | create) what="docker compose $sub" ;;
    *) [ "$force" = 1 ] || continue; what="docker compose $sub --force-recreate" ;;
  esac

  dirs=()
  [ -n "$pd" ] && dirs+=("$(abspath "$eff" "$pd")")
  for f in ${files[@]+"${files[@]}"}; do
    f=$(abspath "$eff" "$f")
    if [ "$f" = "$UNKNOWN" ]; then dirs+=("$UNKNOWN"); else dirs+=("$(dirname "$f")"); fi
  done
  [ "${#dirs[@]}" -gt 0 ] || dirs=("$eff")

  for d in "${dirs[@]}"; do
    if is_worktree "$d"; then blocked_dir=$d; blocked_what=$what; break 2; fi
  done
done < <(split_segments "$cmd")

[ -n "$blocked_dir" ] || exit 0

main=
common=$(git -C "$session_cwd" rev-parse --path-format=absolute --git-common-dir 2>/dev/null) && main=$(dirname "$common")

{
  if [ "$blocked_dir" = "$UNKNOWN" ]; then
    echo "Blocked: \`$blocked_what\`: couldn't resolve the compose project directory (shell expansion in cd / --project-directory / -f)."
    echo "Use literal absolute paths so the hook can check them."
  else
    echo "Blocked: \`$blocked_what\` would run from the git worktree $blocked_dir."
  fi
  echo "compose.yaml pins name: nyc-taxi-pipeline, so this recreates the shared Airflow stack with ./dags, ./logs and ./ingestion"
  echo "bind-mounted from the worktree. When the worktree is deleted, the DAGs are deactivated and the task logs are lost."
  if [ -n "$main" ]; then
    echo "Run it from the main checkout (cd $main && docker compose ...), but only if the main checkout's files are what you want to run."
  fi
  echo "Otherwise ask the user to run it."
} >&2
exit 2
