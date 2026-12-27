"""Staging pipeline for deaths data.

DEPRECATED: INSEE's DS_ETAT_CIVIL_DECES_COMMUNES endpoint is no longer
available. The download is disabled via ``enabled: false`` in ``config.yaml``
and this flow is kept for reference until the source is rebuilt; see issue #140.
"""

from flows_staging.shared.models import StagingFlowParams
from flows_staging.shared.staging_base import run_staging_flow
from prefect import flow


DOMAIN_DOWNLOAD = "deaths"


@flow(name=f"staging_{DOMAIN_DOWNLOAD}")
def staging_deaths() -> None:
    run_staging_flow(
        StagingFlowParams(domain="demographics", domain_download=DOMAIN_DOWNLOAD)
    )


if __name__ == "__main__":
    staging_deaths()
