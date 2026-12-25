#!/bin/bash
# ==============================================================
#  Generate the dbt docs site and copy it into the blog output
#  so /docs/ is available in local previews and CI deploys.
# ==============================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
DBT_DIR="$PROJECT_ROOT/french_towns_dbt"
DOCS_DIR="$PROJECT_ROOT/blog/_site/docs"

if [ -x "$PROJECT_ROOT/.venv/bin/dbt" ]; then
  DBT="$PROJECT_ROOT/.venv/bin/dbt"
else
  DBT="dbt"
fi

(cd "$DBT_DIR" && "$DBT" docs generate --profiles-dir . --empty-catalog)

rm -rf "$DOCS_DIR"
mkdir -p "$DOCS_DIR"
cp -a "$DBT_DIR/target/." "$DOCS_DIR/"
