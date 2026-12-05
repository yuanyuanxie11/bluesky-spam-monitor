#!/usr/bin/env bash
# Run any dbt command on the Bluesky project with the settings from .env.
# Usage (from anywhere):  bash include/scripts/run_dbt.sh build
#                         bash include/scripts/run_dbt.sh docs generate
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
if [ -f "$ROOT/.env" ]; then set -a; . "$ROOT/.env"; set +a; fi
case "${SNOWFLAKE_PRIVATE_KEY_PATH:-}" in
  /*) ;;                                                        # already absolute
  *) export SNOWFLAKE_PRIVATE_KEY_PATH="$ROOT/${SNOWFLAKE_PRIVATE_KEY_PATH}" ;;
esac
cd "$ROOT/include/bluesky_dbt"
[ -d dbt_packages/dbt_utils ] || dbt deps --profiles-dir .
dbt "$@" --profiles-dir .
