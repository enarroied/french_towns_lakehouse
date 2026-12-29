#!/bin/bash
# ==============================================================
#  Generate the dbt docs site and copy it into the blog output
#  so /docs/ is available in local previews and CI deploys.
#  Also generate the star schema page (docs/star-schema.html)
#  from dbt artifacts using dbterd.
# ==============================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
DBT_DIR="$PROJECT_ROOT/dbt"
DOCS_DIR="$PROJECT_ROOT/blog/_site/docs"
DBTERD_VERSION="${DBTERD_VERSION:-1.38.1}"

if [ -x "$PROJECT_ROOT/.venv/bin/dbt" ]; then
  DBT="$PROJECT_ROOT/.venv/bin/dbt"
else
  DBT="dbt"
fi

if [ -x "$PROJECT_ROOT/.venv/bin/python" ]; then
  PYTHON="$PROJECT_ROOT/.venv/bin/python"
else
  PYTHON="python3"
fi

(cd "$DBT_DIR" && "$DBT" docs generate --profiles-dir . --empty-catalog)

rm -rf "$DOCS_DIR"
mkdir -p "$DOCS_DIR"
cp -a "$DBT_DIR/target/." "$DOCS_DIR/"

# Build the ERD payload from dbt artifacts, then render the styled page.
uv tool run --from "dbterd==${DBTERD_VERSION}" dbterd run \
  --artifacts-dir "$DBT_DIR/target" \
  --target json \
  --output "$DBT_DIR/target" \
  --output-file-name star-schema.json

"$PYTHON" "$SCRIPT_DIR/render_star_schema_page.py" \
  --erd "$DBT_DIR/target/star-schema.json" \
  --manifest "$DBT_DIR/target/manifest.json" \
  --dbterd-version "$DBTERD_VERSION" \
  --output "$DOCS_DIR/star-schema.html"
