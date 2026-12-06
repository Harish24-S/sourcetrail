#!/usr/bin/env bash
# Blocks a commit if staged files contain an API key or a .env file.
# Install: ln -sf ../../scripts/check-secrets.sh .git/hooks/pre-commit
set -euo pipefail
staged=$(git diff --cached --name-only --diff-filter=ACM)
[ -z "$staged" ] && exit 0
for f in $staged; do
  case "$f" in
    .env.example) ;;
    .env|*/.env|.env.*|*/.env.*) echo "✖ Refusing to commit secret file: $f"; exit 1 ;;
  esac
done
pattern='(sk-tinyfish-[A-Za-z0-9]{16,}|AIza[0-9A-Za-z_-]{30,}|AQ\.[A-Za-z0-9_-]{30,}|sk-lf-[A-Za-z0-9-]{16,}|pk-lf-[A-Za-z0-9-]{16,}|-----BEGIN [A-Z ]*PRIVATE KEY-----)'
if git diff --cached -U0 -- $staged | grep -E '^\+' | grep -qE "$pattern"; then
  echo "✖ A staged change looks like it contains an API key or private key:"
  git diff --cached -U0 -- $staged | grep -nE "$pattern" | sed -E 's/(.{12}).*/\1…/' 
  echo "Remove it (keep keys in .env) and try again."
  exit 1
fi
exit 0
