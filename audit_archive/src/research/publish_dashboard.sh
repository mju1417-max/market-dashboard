#!/bin/sh
# Regenerate the public dashboard snapshot and publish it to GitHub Pages.
# Usage: sh research/publish_dashboard.sh ["optional commit message"]
# Runs the exporter read-only against the 3 market pipelines, then commits and
# pushes dashboard-repo/ to mju1417-max/market-dashboard (main).
set -e

WS=$(cd "$(dirname "$0")/.." && pwd)
REPO="$WS/dashboard-repo"
MSG=${1:-"Update market dashboard snapshot"}

python3 "$WS/research/export_dashboard_json.py" --out "$REPO/data/status.json"

cd "$REPO"
git add -A
if git diff --cached --quiet; then
  echo "no change in snapshot"
  exit 0
fi
git -c user.name="mju1417-max" -c user.email="mju1417-max@users.noreply.github.com" \
    commit -q -m "$MSG"
git push -q origin main
echo "pushed: $(date '+%Y-%m-%d %H:%M:%S %Z')"
