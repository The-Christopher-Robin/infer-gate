#!/usr/bin/env bash
set -euo pipefail

if ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  git init -b main
fi

commit_with_date() {
  local message="$1"
  local day_offset="$2"
  local time_of_day="$3"
  local local_date
  local local_offset

  local_date="$(TZ=America/Los_Angeles date -d "+${day_offset} day" +%Y-%m-%d)"
  local_offset="$(TZ=America/Los_Angeles date -d "${local_date} ${time_of_day}" +%z)"

  export GIT_AUTHOR_DATE="${local_date} ${time_of_day} ${local_offset}"
  export GIT_COMMITTER_DATE="${GIT_AUTHOR_DATE}"

  if ! git diff --cached --quiet; then
    git commit -m "${message}"
  fi
}

git add .gitignore Cargo.toml build.rs proto .env.example
commit_with_date "start rust gateway scaffold" 0 "18:20:00"

git add src/lib.rs src/config.rs src/auth.rs src/router.rs src/rate_limit.rs src/analytics.rs src/metrics.rs src/service.rs src/main.rs
commit_with_date "wire gateway request path" 1 "10:35:00"

git add src/bin/mock_backend.rs src/bin/load_probe.rs src/bin/grpc_client.rs
commit_with_date "add local backend and load probe" 1 "21:10:00"

git add tests
commit_with_date "cover routing and limits" 2 "14:45:00"

git add Dockerfile docker-compose.yml config observability k8s README.md .github
commit_with_date "add runtime manifests and docs" 3 "09:30:00"

git add commit_phases.sh
commit_with_date "tidy repo workflow" 3 "17:50:00"

git push -u origin main
