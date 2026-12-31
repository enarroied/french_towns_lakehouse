"""Generate a GeoPackage of commune centroids for QField data collection.

Produces:
  <project-dir>/communes.gpkg — Point layer with id, name, department_code,
                       department_name, visited (bool), visit_date, photo

Usage:
  uv run python generate_qfield/communes/generate_communes_gpkg.py
  uv run python generate_qfield/communes/generate_communes_gpkg.py --department 75
  uv run python generate_qfield/communes/generate_communes_gpkg.py --project-dir ~/qgis_projects/communes --force
"""

from __future__ import annotations

import argparse
import os
import sqlite3
from pathlib import Path

import duckdb
from dotenv import find_dotenv
from dotenv import load_dotenv


load_dotenv(find_dotenv())

DEFAULT_PROJECT_DIR = Path.home() / "qgis_projects" / "communes"


def has_field_data(gpkg_path: Path) -> bool:
    """Return True if the GeoPackage already contains collected field data."""
    if not gpkg_path.exists():
        return False
    conn = sqlite3.connect(str(gpkg_path))
    try:
        count = conn.execute(
            "SELECT COUNT(*) FROM communes WHERE visited = 1 OR photo IS NOT NULL"
        ).fetchone()[0]
    finally:
        conn.close()
    return count > 0


def create_gpkg(department: str | None, project_dir: Path) -> int:
    out_dir = project_dir / "out"
    gpkg_path = out_dir / "communes.gpkg"

    if gpkg_path.exists() and has_field_data(gpkg_path):
        raise SystemExit(
            f"Refusing to overwrite {gpkg_path}: it contains collected field data "
            "(visited/photo rows). Use --force only if you really want to reset "
            "the project to a fresh baseline."
        )

    out_dir.mkdir(parents=True, exist_ok=True)

    conn = duckdb.connect()
    conn.execute("INSTALL spatial; LOAD spatial;")
    conn.execute("INSTALL iceberg; LOAD iceberg;")
    conn.execute(f"""
        CREATE SECRET polaris_secret (
            TYPE iceberg,
            CLIENT_ID '{os.environ["POLARIS_CLIENT_ID"]}',
            CLIENT_SECRET '{os.environ["POLARIS_CLIENT_SECRET"]}',
            URI 'http://localhost:8181/api/catalog'
        )
    """)
    conn.execute("""
        ATTACH 'french_towns' AS polaris (
            TYPE iceberg,
            URI 'http://localhost:8181/api/catalog',
            SECRET 'polaris_secret'
        )
    """)

    where = f"AND c.department_code = '{department}'" if department else ""

    conn.execute(f"""
        COPY (
            SELECT c.commune_entity_id::VARCHAR(5) AS id,
                   c.name::VARCHAR(255) AS name,
                   c.department_code::VARCHAR(3) AS department_code,
                   c.department_name::VARCHAR(255) AS department_name,
                   ST_GeomFromWKB(g.centroid_wkb) AS geom,
                   FALSE AS visited,
                   NULL::DATE AS visit_date,
                   NULL::VARCHAR AS photo
            FROM polaris.lakehouse.dim_communes c
            JOIN polaris.lakehouse.dim_geography g
                ON c.commune_entity_id = g.geography_entity_id
               AND g.is_current
            WHERE c.is_current
            {where}
        ) TO '{gpkg_path}' (FORMAT GDAL, DRIVER 'GPKG')
    """)

    count = conn.execute(
        f"""
        SELECT count(*)
        FROM polaris.lakehouse.dim_communes c
        WHERE c.is_current
        {where}
        """
    ).fetchone()[0]
    conn.close()
    return count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate a GeoPackage of commune centroids for QField"
    )
    parser.add_argument(
        "--department",
        "-d",
        help="Filter by department code (e.g. 75). Omit for all communes.",
    )
    parser.add_argument(
        "--project-dir",
        type=Path,
        default=DEFAULT_PROJECT_DIR,
        help=f"Output project directory (default: {DEFAULT_PROJECT_DIR})",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite an existing GeoPackage even if it contains field data",
    )
    args = parser.parse_args()

    num = create_gpkg(args.department, args.project_dir)
    print(
        f"{num} communes → {args.project_dir / 'out' / 'communes.gpkg'}"
        if num
        else "No data found."
    )


if __name__ == "__main__":
    main()
