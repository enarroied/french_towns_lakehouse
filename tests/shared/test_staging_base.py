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


class _FakeMinioClient:
    def __init__(self, keys: list[str]):
        self.keys = set(keys)
        self.copied: list[tuple[str, str, str, str]] = []
        self.deleted: list[tuple[str, str]] = []

    def list_objects_v2(self, **kwargs) -> dict:
        prefix = kwargs["Prefix"]
        return {
            "Contents": [
                {"Key": key} for key in sorted(self.keys) if key.startswith(prefix)
            ]
        }

    def copy_object(self, **kwargs) -> None:
        source = kwargs["CopySource"]
        self.copied.append(
            (source["Bucket"], source["Key"], kwargs["Bucket"], kwargs["Key"])
        )

    def delete_object(self, **kwargs) -> None:
        self.deleted.append((kwargs["Bucket"], kwargs["Key"]))


def test_archive_old_versions_archives_all_matching_variants():
    fake = _FakeMinioClient(
        [
            "dim_source/sources.csv",
            "dim_source/sources_1.csv",
            "dim_source/sources_20261227T124843.csv",
            "dim_source/bridge_model_sources.csv",
            "dim_source/bridge_model_sources_1.csv",
            "labels/sources_old.csv",
        ]
    )

    archived = staging_base._archive_old_versions_if_exists(
        fake,
        "staging-current",
        "evidence-archive",
        "dim_source",
        "sources",
        ".csv",
    )

    assert set(archived) == {
        "dim_source/sources.csv",
        "dim_source/sources_1.csv",
        "dim_source/sources_20261227T124843.csv",
    }
    assert {k for _, _, _, k in fake.copied} == set(archived)
    assert {k for _, k in fake.deleted} == set(archived)


def test_archive_old_versions_can_keep_active_file():
    active = "dim_source/sources_20261227T124843.csv"
    fake = _FakeMinioClient(
        [
            "dim_source/sources.csv",
            "dim_source/sources_1.csv",
            active,
        ]
    )

    archived = staging_base._archive_old_versions_if_exists(
        fake,
        "staging-current",
        "evidence-archive",
        "dim_source",
        "sources",
        ".csv",
        keep_location=active,
    )

    assert set(archived) == {"dim_source/sources.csv", "dim_source/sources_1.csv"}
    assert active not in {k for _, _, _, k in fake.copied}
    assert active not in {k for _, k in fake.deleted}
