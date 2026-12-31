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
MERMAID_VERSION="${MERMAID_VERSION:-11.12.0}"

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

# CI has no warehouse services: use the offline ci target for docs generation.
if [ "${CI:-false}" = "true" ]; then
  DBT_TARGET="${DBT_TARGET:-ci}"
else
  DBT_TARGET="${DBT_TARGET:-dev}"
fi

(cd "$DBT_DIR" && "$DBT" docs generate --profiles-dir . --empty-catalog --target "$DBT_TARGET")

rm -rf "$DOCS_DIR"
mkdir -p "$DOCS_DIR"
cp -a "$DBT_DIR/target/." "$DOCS_DIR/"

# Bundle the ER renderer alongside the generated page so it works offline.
curl -fsSL --retry 2 --retry-delay 1 \
  "https://cdn.jsdelivr.net/npm/mermaid@${MERMAID_VERSION}/dist/mermaid.min.js" \
  -o "$DOCS_DIR/mermaid.min.js"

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
