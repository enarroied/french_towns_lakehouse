"""Generate a GeoPackage of monument points for QField data collection.

Produces:
  out/monuments.gpkg — Point layer with reference, name, domain,
                       protection_level, commune_name, department,
                       visited (bool), photo (varchar)

Usage:
  uv run python generate_qfield/monuments/generate_monuments_gpkg.py
  uv run python generate_qfield/monuments/generate_monuments_gpkg.py --department 75
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import duckdb
from dotenv import find_dotenv
from dotenv import load_dotenv


load_dotenv(find_dotenv())

OUT_DIR = Path(__file__).parent / "out"
GPKG_PATH = OUT_DIR / "monuments.gpkg"


def create_gpkg(department: str | None) -> int:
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
            SELECT DISTINCT ON (m.reference)
                m.reference::VARCHAR(10)          AS reference,
                m.name::VARCHAR(255)              AS name,
                m.domain::VARCHAR(100)            AS domain,
                m.denomination::VARCHAR(255)      AS denomination,
                m.protection_level::VARCHAR(10)   AS protection_level,
                m.nature::VARCHAR(50)             AS nature,
                m.century::VARCHAR(255)           AS century,
                m.longitude::DOUBLE               AS longitude,
                m.latitude::DOUBLE                AS latitude,
                c.name::VARCHAR(255)              AS commune_name,
                c.department_code::VARCHAR(3)     AS department_code,
                c.department_name::VARCHAR(255)   AS department_name,
                ST_Point(m.longitude, m.latitude) AS geom,
                FALSE                             AS visited,
                NULL::VARCHAR                     AS photo
            FROM polaris.lakehouse.dim_monument m
            JOIN polaris.lakehouse.bridge_monument_communes b
                ON m.monument_entity_id = b.monument_entity_id
            JOIN polaris.lakehouse.dim_communes c
                ON b.commune_entity_id = c.commune_entity_id
               AND c.is_current
            WHERE m.is_current
            {where}
            ORDER BY m.reference, b.is_primary DESC
        ) TO '{GPKG_PATH}' (FORMAT GDAL, DRIVER 'GPKG')
    """)

    count = conn.execute(
        """
        SELECT count(*)
        FROM polaris.lakehouse.dim_monument
        WHERE is_current
        """
    ).fetchone()[0]
    conn.close()
    return count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate a GeoPackage of monument points for QField"
    )
    parser.add_argument(
        "--department",
        "-d",
        help="Filter by department code (e.g. 75). Omit for all monuments.",
    )
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    num = create_gpkg(args.department)
    suffix = f" in department {args.department}" if args.department else ""
    print(f"{num} monuments{suffix} → {GPKG_PATH}" if num else "No data found.")


if __name__ == "__main__":
    main()
