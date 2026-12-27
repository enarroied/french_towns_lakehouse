from flows_staging.shared import staging_base
from flows_staging.shared.models import StagingFlowParams


def test_run_staging_flow_skips_disabled_download(monkeypatch):
    monkeypatch.setattr(
        staging_base,
        "get_config",
        lambda: {
            "downloads": [
                {
                    "name": "deaths",
                    "enabled": False,
                    "deprecated_reason": "deprecated source",
                }
            ]
        },
    )
    called: list[str] = []
    monkeypatch.setattr(staging_base, "preflight", lambda: called.append("preflight"))

    staging_base.run_staging_flow(
        StagingFlowParams(domain="demographics", domain_download="deaths")
    )

    assert called == []
