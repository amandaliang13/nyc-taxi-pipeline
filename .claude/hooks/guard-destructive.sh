#!/usr/bin/env bash
# PreToolUse(Bash):
#   DROP / TRUNCATE sent to the database               -> deny (exit 2)
#   dbt ... --full-refresh (or -f, DBT_FULL_REFRESH)   -> permissionDecision "ask"
#
# "Sent to the database" means the command holds the SQL *and* runs a database
# client: psql, pgcli, python (psycopg / sqlalchemy), docker (compose) exec, or
# dbt run-operation / dbt show. So grep, git and rg over SQL text stay allowed.
# `dropdb` counts on its own. ALTER TABLE ... DROP COLUMN counts as a DROP.
# Exception: the throwaway nyc_taxi_test_* databases (tests/test_idempotency.py)
# may be dropped.
#
# --full-refresh can't be denied outright: adding a column to fact_trips needs it
# (on_schema_change='fail'). It also drops and rebuilds every month of
# fact_trips, so ask first.
#
# Limits: SQL in a file (psql -f x.sql) or inside a script isn't seen.
# Must run on macOS /bin/bash 3.2: no associative arrays, no ${x,,}, no set -u.

input=$(cat)

if ! command -v jq >/dev/null 2>&1; then
  case "$input" in
    *[Dd][Rr][Oo][Pp]* | *[Tt][Rr][Uu][Nn][Cc][Aa][Tt][Ee]* | *full-refresh* | *dbt*)
      echo "guard-destructive: jq is not installed, so this command can't be checked. Install jq." >&2; exit 2 ;;
    *) exit 0 ;;
  esac
fi

cmd=$(jq -r '.tool_input.command // empty' <<<"$input")
[ -n "$cmd" ] || exit 0

# shellcheck source=lib/cmdline.sh
. "$(dirname "$0")/lib/cmdline.sh"

is_true() { case "$1" in 1 | [Tt]rue | TRUE) return 0 ;; *) return 1 ;; esac; }

client=0       # some segment runs a database client
dropdb_bad=0   # a dropdb of something other than nyc_taxi_test_*
refresh=0      # a dbt call with full refresh
env_refresh=0  # `export DBT_FULL_REFRESH=1` seen earlier in the command

while IFS= read -r seg; do
  tokenize "$seg"
  n=${#TOKS[@]}
  [ "$CW" -lt "$n" ] || continue
  word=${TOKS[$CW]}

  is_dbt=0
  dropdb=0
  case "$word" in
    psql | */psql | pgcli | python | python3 | python3.* | */python | */python3 | */python3.*) client=1 ;;
    docker | */docker)
      if has_tok exec; then client=1; has_tok dropdb && dropdb=1; fi ;;
    dropdb | */dropdb) dropdb=1 ;;
    dbt | */dbt) is_dbt=1 ;;
    uv | */uv | uvx | poetry | pipenv)
      { has_tok python || has_tok python3; } && client=1
      has_tok dbt && is_dbt=1 ;;
    export)
      for t in "${TOKS[@]}"; do
        case "$t" in DBT_FULL_REFRESH=*) is_true "${t#*=}" && env_refresh=1 ;; esac
      done ;;
  esac

  if [ "$dropdb" = 1 ]; then
    test_db=0
    for t in "${TOKS[@]}"; do case "$t" in nyc_taxi_test_*) test_db=1 ;; esac; done
    [ "$test_db" = 1 ] || dropdb_bad=1
  fi

  if [ "$is_dbt" = 1 ]; then
    { has_tok run-operation || has_tok show; } && client=1
    flag=$env_refresh
    for t in ${ASSIGNS[@]+"${ASSIGNS[@]}"}; do
      case "$t" in DBT_FULL_REFRESH=*) is_true "${t#*=}" && flag=1 ;; esac
    done
    { has_tok --full-refresh || has_tok -f; } && flag=1
    for t in "${TOKS[@]}"; do case "$t" in --full-refresh=*) is_true "${t#*=}" && flag=1 ;; esac; done
    [ "$flag" = 1 ] && refresh=1
  fi
done < <(split_segments "$cmd")

# --- DROP / TRUNCATE -> deny --------------------------------------------------
# The SQL usually sits inside one quoted argument or a heredoc, so match it on
# the whole command rather than per segment.
lc=$(printf '%s' "$cmd" | tr '[:upper:]' '[:lower:]')
count() { grep -oE "$1" <<<"$lc" | wc -l | tr -d ' '; }
B='(^|[^[:alnum:]_])'   # word boundary, portable to BSD grep
DROP_RE="${B}drop[[:space:]]+(table|schema|database|view|materialized[[:space:]]+view|column|index|sequence|owned|type|function|extension)([^[:alnum:]_]|$)"
TRUNCATE_RE="${B}truncate([[:space:]]+(table|only))*[[:space:]]+[\"[:alpha:]_]"
TESTDB_RE="${B}drop[[:space:]]+database[[:space:]]+(if[[:space:]]+exists[[:space:]]+)?\"?nyc_taxi_test_"

sql_bad=0
if [ "$client" = 1 ]; then
  destructive=$(( $(count "$DROP_RE") + $(count "$TRUNCATE_RE") ))
  [ "$destructive" -gt "$(count "$TESTDB_RE")" ] && sql_bad=1
fi

if [ "$sql_bad" = 1 ] || [ "$dropdb_bad" = 1 ]; then
  {
    echo "Blocked: this command sends DROP / TRUNCATE (or dropdb) to the database."
    echo "The warehouse is rebuilt by the pipeline, not by hand: raw.trips reloads per month (scripts/backfill.sh),"
    echo "and dbt replaces the relations it owns. Only the throwaway nyc_taxi_test_* databases may be dropped."
    echo "If this is really needed, ask the user to run it themselves."
  } >&2
  exit 2
fi

# --- dbt --full-refresh -> ask -------------------------------------------------
if [ "$refresh" = 1 ]; then
  reason="dbt --full-refresh drops and rebuilds incremental models and seeds: fact_trips is rebuilt for every month from raw.trips. It is needed after a column is added to fact_trips (on_schema_change='fail'). To rebuild only from one month on, use --vars '{fact_rebuild_from: \"YYYY-MM\"}' instead. Confirm that a full refresh is intended."
  jq -n --arg r "$reason" '{hookSpecificOutput: {hookEventName: "PreToolUse", permissionDecision: "ask", permissionDecisionReason: $r}}'
fi
exit 0
