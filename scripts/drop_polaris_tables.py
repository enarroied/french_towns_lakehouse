"""
Drop all lakehouse Iceberg tables from the Polaris catalog via REST API.

Use this when MinIO data is wiped but Polaris still has stale table
registrations pointing to non-existent metadata files.

Idempotent — safe to run multiple times.
"""

import os

import httpx
from dotenv import find_dotenv
from dotenv import load_dotenv


load_dotenv(find_dotenv())

TABLES = [
    "dim_communes",
    "dim_geography",
    "dim_zip_codes",
    "bridge_communes_zip_codes",
    "fact_population",
    "fact_salaries",
    "bridge_neighbour_communes",
    "bridge_neighbour_communes_symmetric",
    "fact_equipment",
    "dim_equipment",
    "dim_labels",
    "dim_source",
    "dim_calendar",
    "bridge_source_links",
    "fact_unemployment",
    "dim_criminality_indicateur",
    "fact_criminality",
    "fact_income",
    "dim_monument",
    "bridge_monument_communes",
    "mart_commune_monument_stats",
    "fact_classification_history",
    "mart_population_evolution",
]

API_BASE = "http://localhost:8181/api/catalog/v1"
CATALOG = "french_towns"
NAMESPACE = "lakehouse"
REALM = "POLARIS"
CLIENT_ID = os.environ["POLARIS_CLIENT_ID"]
CLIENT_SECRET = os.environ["POLARIS_CLIENT_SECRET"]


def _get_token() -> str:
    resp = httpx.post(
        f"{API_BASE}/oauth/tokens",
        auth=(CLIENT_ID, CLIENT_SECRET),
        headers={"Polaris-Realm": REALM},
        data={"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"},
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def drop_table(token: str, table_name: str) -> None:
    url = f"{API_BASE}/{CATALOG}/namespaces/{NAMESPACE}/tables/{table_name}?purgeRequested=false"
    resp = httpx.delete(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Polaris-Realm": REALM,
        },
    )
    if resp.status_code == 204:
        print(f"  ✅ Dropped {table_name}")
    elif resp.status_code == 404:
        print(f"  ⏭️  Table {table_name} not found (already clean)")
    else:
        print(f"  ❌ Failed to drop {table_name}: {resp.status_code} {resp.text}")


def main() -> None:
    print("Authenticating with Polaris...")
    token = _get_token()
    print(f"Dropping {len(TABLES)} tables from {NAMESPACE} namespace...")
    for tbl in TABLES:
        drop_table(token, tbl)
    print("Done.")


if __name__ == "__main__":
    main()
