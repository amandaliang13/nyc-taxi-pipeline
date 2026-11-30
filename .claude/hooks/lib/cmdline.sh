# Shell-command helpers for the PreToolUse(Bash) guards. Sourced, not executed.
# Must run on macOS /bin/bash 3.2: no associative arrays, no ${x,,}, no set -u.
#
# This is not a shell parser. Quotes are not paired, so a separator inside a
# quoted string (`-c "DROP ...; ..."`) splits there too, and paths with spaces
# split into two words. The guards are written so that these errors fail closed
# or don't matter.

# split_segments CMD: print CMD's simple commands, one per line. Splits on
# && || ; | & and newlines, joins backslash-newline continuations, and drops
# ( ) { } so `(cd X && docker compose up)` still reads as cd, then compose.
#
# Command substitutions run too. Each one, innermost first, is split as a
# command of its own, and the outer command keeps a `$` word in its place:
# `cd "$(...)"` leaves the cd target `$`, which the guards treat as a value
# they can't resolve.
split_segments() {
  local s=$1 nl=$'\n' tick='`' subs= found i=0
  local sub_re='\$\([^()]*\)|`[^`]*`'
  s=${s//$'\\\n'/ }
  while [ "$i" -lt 10 ]; do
    found=$(printf '%s\n' "$s" | grep -oE "$sub_re") || break
    found=$(printf '%s\n' "$found" | sed -E 's/^\$\(//; s/\)$//; s/^`//; s/`$//')
    subs=$subs$nl$found
    s=$(printf '%s\n' "$s" | sed -E "s/$sub_re/\$/g")
    i=$((i + 1))
  done
  s=$s$subs
  s=${s//'&&'/$nl}
  s=${s//'||'/$nl}
  s=${s//';'/$nl}
  s=${s//'|'/$nl}
  s=${s//'&'/$nl}
  # Substitutions left over (unbalanced, or over several lines) end the word
  # with `$` and start a new segment.
  s=${s//'$('/\$$nl}
  s=${s//$tick/$tick$nl}
  s=${s//'('/ }
  s=${s//')'/ }
  s=${s//'{'/ }
  s=${s//'}'/ }
  printf '%s\n' "$s"
}

# tokenize SEG: set TOKS to SEG's whitespace-separated words with quote
# characters removed, and CW to the index of the command word: the first word
# after VAR=value assignments, wrappers (sudo, env, time, ...) and shell
# keywords. ASSIGNS gets the VAR=value words. CW = ${#TOKS[@]} when the
# segment has no command word.
tokenize() {
  local t i n
  set -f
  # shellcheck disable=SC2206  # word splitting is the point here
  TOKS=($1)
  set +f
  n=${#TOKS[@]}
  i=0
  while [ "$i" -lt "$n" ]; do
    t=${TOKS[$i]//\"/}
    t=${t//\'/}
    TOKS[$i]=$t
    i=$((i + 1))
  done
  CW=0
  ASSIGNS=()
  while [ "$CW" -lt "$n" ]; do
    case "${TOKS[$CW]}" in
      if | then | else | elif | do | while | until | '!' | time | sudo | env | nohup | command | builtin | exec) ;;
      [A-Za-z_]*=*) ASSIGNS+=("${TOKS[$CW]}") ;;
      *) break ;;
    esac
    CW=$((CW + 1))
  done
}

# has_tok WORD: true when WORD is one of the segment's words after the command word.
has_tok() {
  local i=$((CW + 1))
  while [ "$i" -lt "${#TOKS[@]}" ]; do
    [ "${TOKS[$i]}" = "$1" ] && return 0
    i=$((i + 1))
  done
  return 1
}
