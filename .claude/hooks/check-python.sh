#!/bin/bash
# PostToolUse hook: after an edit to app/*.py or tests/*.py, compile the file and
# run the test suite. Exit 2 sends the failure output back to Claude.
file=$(jq -r '.tool_input.file_path // empty')
case "$file" in
  */app/*.py|*/tests/*.py) ;;
  *) exit 0 ;;
esac
cd "$CLAUDE_PROJECT_DIR" || exit 0

if ! out=$(python3 -m py_compile "$file" 2>&1); then
  echo "py_compile failed for $file:" >&2
  echo "$out" >&2
  exit 2
fi

# Skip the suite when dev deps are not installed (pip install -r requirements-dev.txt).
python3 -c "import pytest, flask" 2>/dev/null || exit 0

if ! out=$(python3 -m pytest tests/ -q -x 2>&1); then
  echo "pytest failed after editing $file:" >&2
  echo "$out" | tail -40 >&2
  exit 2
fi
exit 0
