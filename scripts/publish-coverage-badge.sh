#!/usr/bin/env bash
# Run in a disposable CI checkout after all main CI jobs pass.
set -euo pipefail
[[ $PERCENTAGE =~ ^(100\.0|[0-9]{1,2}\.[0-9])%$ ]]
if git show-ref --verify --quiet refs/remotes/origin/coverage-badge; then
  git switch --track origin/coverage-badge
  # An older run can finish after a newer run or be manually rerun.
  previous=$(cat revision)
  if git merge-base --is-ancestor "$GITHUB_SHA" "$previous"; then
    exit 0
  fi
else
  git switch --orphan coverage-badge
fi

printf '%s\n' "$GITHUB_SHA" > revision
cat > coverage.svg <<SVG
<svg xmlns="http://www.w3.org/2000/svg" width="140" height="20" role="img" aria-label="Coverage: $PERCENTAGE">
  <title>Line coverage: $PERCENTAGE</title>
  <rect width="140" height="20" rx="3" fill="#17638a"/>
  <path d="M3 0h79v20H3a3 3 0 0 1-3-3V3a3 3 0 0 1 3-3" fill="#555"/>
  <g fill="#fff" text-anchor="middle" font-family="Verdana,sans-serif" font-size="11">
    <text x="41" y="14">coverage</text>
    <text x="111" y="14">$PERCENTAGE</text>
  </g>
</svg>
SVG
git add coverage.svg revision
git -c user.name='github-actions[bot]' -c user.email='41898282+github-actions[bot]@users.noreply.github.com' commit -m "Update line coverage to $PERCENTAGE"
git push origin HEAD:refs/heads/coverage-badge
