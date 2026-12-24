#!/bin/sh
# Refuse tracked code that delivers text into an agent session without Agent Bridge.
# Run from the repository root. Reviewed exceptions belong in bridge-only.allow.
set -u

closing='bridge-only: deliver text through Agent Bridge or add a reviewed bridge-only.allow line.'

fail_git() {
  echo "bridge-only: $1 failed; cannot verify tracked files" >&2
  printf '%s\n' "$closing"
  exit 1
}

tmp=$(mktemp -d "${TMPDIR:-/tmp}/bridge-only.XXXXXX") || {
  echo 'bridge-only: cannot create temporary directory' >&2
  printf '%s\n' "$closing"
  exit 1
}
trap 'rm -rf -- "$tmp"' 0 1 2 15

: > "$tmp/entries"
: > "$tmp/used"
: > "$tmp/unallowed"
: > "$tmp/violations"
failed=0

if [ -f bridge-only.allow ]; then
  lineno=0
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    case $line in
      ''|'#'*) continue ;;
    esac
    case $line in
      *'|'*) ;;
      *)
        printf 'bridge-only.allow:%s: expected path|literal substring\n' "$lineno" >&2
        failed=1
        continue
        ;;
    esac
    entry_path=${line%%|*}
    entry_sub=${line#*|}
    if [ -z "$entry_path" ] || [ -z "$entry_sub" ]; then
      printf 'bridge-only.allow:%s: empty path or literal substring\n' "$lineno" >&2
      failed=1
      continue
    fi
    case $entry_path in
      /*|../*|*/../*|*/..)
        printf 'bridge-only.allow:%s: path must be repository-relative\n' "$lineno" >&2
        failed=1
        continue
        ;;
    esac
    printf '%s %s\n' "$lineno" "$line" >> "$tmp/entries"
  done < bridge-only.allow
fi

if plugin_list=$(git ls-files 2>"$tmp/git.err"); then
  printf '%s\n' "$plugin_list" | while IFS= read -r path; do
    case $path in
      plugins/*.js|*/plugins/*.js|plugins/*.ts|*/plugins/*.ts)
        printf '%s\n' "$path"
        ;;
    esac
  done > "$tmp/plugins"
else
  cat "$tmp/git.err" >&2
  fail_git 'git ls-files'
fi

if [ -s "$tmp/plugins" ]; then
  while IFS= read -r plugin; do
    covered=0
    while IFS= read -r rec; do
      [ -n "$rec" ] || continue
      entry_lineno=${rec%% *}
      entry_line=${rec#* }
      entry_path=${entry_line%%|*}
      entry_sub=${entry_line#*|}
      [ "$entry_path" = "$plugin" ] || continue
      if git grep -F -q -e "$entry_sub" -- "$plugin" 2>"$tmp/git.err"; then
        covered=1
        printf '%s\n' "$entry_lineno" >> "$tmp/used"
      else
        status=$?
        if [ "$status" -gt 1 ]; then
          cat "$tmp/git.err" >&2
          fail_git 'git grep'
        fi
      fi
    done < "$tmp/entries"
    if [ "$covered" -eq 0 ]; then
      printf '%s: plugin file requires a bridge-only.allow entry\n' "$plugin" >> "$tmp/violations"
    fi
  done < "$tmp/plugins"
fi

scan() {
  git grep -nIE \
    -e 'additionalContext|additional_context|hookSpecificOutput|systemMessage|system_message' \
    -e 'turn/start|turn/steer|thread/inject|inject_items|prompt_async|session\.prompt|/session/[^/[:space:]]+/(message|prompt|command|shell)' \
    -e 'append-prompt|submit-prompt|appendPrompt|submitPrompt|showToast|experimental\.chat|chat\.message|input-format|@opencode-ai/plugin' \
    -e 'claude/channel|notifications/claude|sampling/createMessage|create_message|create_elicitation|notify_logging_message' \
    -e 'send-keys|paste-buffer|TIOCSTI|/dev/tty|/dev/pts' \
    -e "hook[[:space:]]+(context|search)|conversations[[:space:]]+hook|[\"']hook[\"'][[:space:]]*,[[:space:]]*[\"'](context|search)[\"']|[\"']conversations[\"'][[:space:]]*,[[:space:]]*[\"']hook[\"']" \
    -- . \
    ':(exclude)*.md' \
    ':(exclude)tests/**' \
    ':(exclude)**/tests/**' \
    ':(exclude)test/**' \
    ':(exclude)**/test/**' \
    ':(exclude)*.test.*' \
    ':(exclude)*_test.*' \
    ':(exclude)*check-bridge-only.sh' \
    ':(exclude)bridge-only.allow'
}

if matches=$(scan 2>"$tmp/git.err"); then
  grep_status=0
else
  grep_status=$?
fi
if [ "$grep_status" -gt 1 ]; then
  cat "$tmp/git.err" >&2
  fail_git 'git grep'
fi
if [ "$grep_status" -eq 0 ] && [ -n "$matches" ]; then
  printf '%s\n' "$matches" > "$tmp/hits"
else
  : > "$tmp/hits"
fi

while IFS= read -r hit; do
  [ -n "$hit" ] || continue
  hit_path=${hit%%:*}
  rest=${hit#*:}
  hit_text=${rest#*:}
  allowed=0
  while IFS= read -r rec; do
    [ -n "$rec" ] || continue
    entry_lineno=${rec%% *}
    entry_line=${rec#* }
    entry_path=${entry_line%%|*}
    entry_sub=${entry_line#*|}
    [ "$entry_path" = "$hit_path" ] || continue
    case $hit_text in
      *"$entry_sub"*)
        allowed=1
        printf '%s\n' "$entry_lineno" >> "$tmp/used"
        ;;
    esac
  done < "$tmp/entries"
  if [ "$allowed" -eq 0 ]; then
    printf '%s\n' "$hit" >> "$tmp/unallowed"
  fi
done < "$tmp/hits"

while IFS= read -r rec; do
  [ -n "$rec" ] || continue
  entry_lineno=${rec%% *}
  entry_line=${rec#* }
  if ! grep -Fx -- "$entry_lineno" "$tmp/used" >/dev/null 2>&1; then
    printf 'bridge-only.allow:%s: stale entry: %s\n' "$entry_lineno" "$entry_line" >> "$tmp/violations"
  fi
done < "$tmp/entries"

if [ -s "$tmp/unallowed" ]; then
  cat "$tmp/unallowed"
  failed=1
fi
if [ -s "$tmp/violations" ]; then
  cat "$tmp/violations"
  failed=1
fi
if [ "$failed" -ne 0 ]; then
  printf '%s\n' "$closing"
  exit 1
fi
exit 0
