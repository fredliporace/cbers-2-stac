"""archive_stats_test

Offline tests: CloudWatch, OpenSearch and STS responses are stubbed, so no
LocalStack or AWS account is needed.
"""

import datetime
import json

import boto3
import pytest
from botocore.stub import ANY, Stubber

from utils import archive_stats
from utils.archive_stats import (
    ArchiveStats,
    StacStats,
    find_stac_domain,
    format_report,
    format_size,
    get_archive_stats,
    get_stac_stats,
)

NOW = datetime.datetime(2026, 12, 16, 17, 0, tzinfo=datetime.timezone.utc)
DAY1 = datetime.datetime(2026, 12, 13, 17, 0, tzinfo=datetime.timezone.utc)
DAY2 = datetime.datetime(2026, 12, 14, 17, 0, tzinfo=datetime.timezone.utc)


def _client(service):
    """Client with dummy credentials, used only with a Stubber."""
    return boto3.client(
        service,
        region_name="us-west-2",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )


def _stats_params(metric, dims, statistic="Average", period=86400):
    """Expected get_metric_statistics params."""
    return {
        "Namespace": "AWS/S3" if period == 86400 else "AWS/ES",
        "MetricName": metric,
        "Dimensions": dims,
        "StartTime": ANY,
        "EndTime": ANY,
        "Period": period,
        "Statistics": [statistic],
    }


def _bucket_dims(storage_type):
    """S3 metric dimensions."""
    return [
        {"Name": "BucketName", "Value": "brazil-eosats"},
        {"Name": "StorageType", "Value": storage_type},
    ]


def test_get_archive_stats_sums_storage_types_on_newest_day():
    """Size is the sum over storage types on the newest object-count day."""
    cloudwatch = _client("cloudwatch")
    with Stubber(cloudwatch) as stub:
        stub.add_response(
            "get_metric_statistics",
            {
                "Datapoints": [
                    {"Timestamp": DAY1, "Average": 100.0},
                    {"Timestamp": DAY2, "Average": 110.0},
                ]
            },
            _stats_params("NumberOfObjects", _bucket_dims("AllStorageTypes")),
        )
        stub.add_response(
            "list_metrics",
            {
                "Metrics": [
                    {
                        "Namespace": "AWS/S3",
                        "MetricName": "BucketSizeBytes",
                        "Dimensions": _bucket_dims(storage_type),
                    }
                    for storage_type in [
                        "StandardStorage",
                        "IntelligentTieringFAStorage",
                    ]
                ]
            },
            {
                "Namespace": "AWS/S3",
                "MetricName": "BucketSizeBytes",
                "Dimensions": [{"Name": "BucketName", "Value": "brazil-eosats"}],
            },
        )
        # Storage types are read in sorted order
        stub.add_response(
            "get_metric_statistics",
            {
                "Datapoints": [
                    {"Timestamp": DAY1, "Average": 1.0},
                    {"Timestamp": DAY2, "Average": 2000.0},
                ]
            },
            _stats_params(
                "BucketSizeBytes", _bucket_dims("IntelligentTieringFAStorage")
            ),
        )
        stub.add_response(
            "get_metric_statistics",
            {"Datapoints": [{"Timestamp": DAY2, "Average": 500.0}]},
            _stats_params("BucketSizeBytes", _bucket_dims("StandardStorage")),
        )

        stats = get_archive_stats(
            cloudwatch, bucket="brazil-eosats", region="us-west-2", now=NOW
        )
        stub.assert_no_pending_responses()

    assert stats == ArchiveStats(
        bucket="brazil-eosats",
        region="us-west-2",
        date="2026-12-14",
        objects=110,
        size_bytes=2500,
        size_by_storage_type={
            "IntelligentTieringFAStorage": 2000,
            "StandardStorage": 500,
        },
    )


def test_get_archive_stats_without_datapoints_raises():
    """A missing metric (e.g. wrong account) is reported, not printed as zero."""
    cloudwatch = _client("cloudwatch")
    with Stubber(cloudwatch) as stub:
        stub.add_response(
            "get_metric_statistics",
            {"Datapoints": []},
            _stats_params("NumberOfObjects", _bucket_dims("AllStorageTypes")),
        )
        with pytest.raises(RuntimeError, match="No NumberOfObjects"):
            get_archive_stats(
                cloudwatch, bucket="brazil-eosats", region="us-west-2", now=NOW
            )


def test_get_stac_stats_uses_newest_maximum():
    """The newest hourly Maximum of SearchableDocuments is the item count."""
    cloudwatch = _client("cloudwatch")
    hour1 = datetime.datetime(2026, 12, 16, 15, 4, tzinfo=datetime.timezone.utc)
    hour2 = datetime.datetime(2026, 12, 16, 16, 4, tzinfo=datetime.timezone.utc)
    with Stubber(cloudwatch) as stub:
        stub.add_response(
            "get_metric_statistics",
            {
                "Datapoints": [
                    {"Timestamp": hour2, "Maximum": 1145627.0},
                    {"Timestamp": hour1, "Maximum": 1145600.0},
                ]
            },
            _stats_params(
                "SearchableDocuments",
                [
                    {"Name": "DomainName", "Value": "cbers2stac-test"},
                    {"Name": "ClientId", "Value": "123456789012"},
                ],
                statistic="Maximum",
                period=3600,
            ),
        )
        stats = get_stac_stats(
            cloudwatch,
            domain="cbers2stac-test",
            account_id="123456789012",
            region="us-west-2",
            now=NOW,
        )
    assert stats == StacStats(
        domain="cbers2stac-test",
        region="us-west-2",
        timestamp="2026-12-16 16:04 UTC",
        items=1145627,
    )


def test_find_stac_domain():
    """Only the domain with the stack prefix is chosen."""
    opensearch = _client("opensearch")
    with Stubber(opensearch) as stub:
        stub.add_response(
            "list_domain_names",
            {
                "DomainNames": [
                    {"DomainName": "other-domain"},
                    {"DomainName": "cbers2stac0788a-abc"},
                ]
            },
        )
        assert find_stac_domain(opensearch) == "cbers2stac0788a-abc"


def test_find_stac_domain_ambiguous_raises():
    """Two matching domains need --stac-domain."""
    opensearch = _client("opensearch")
    with Stubber(opensearch) as stub:
        stub.add_response(
            "list_domain_names",
            {
                "DomainNames": [
                    {"DomainName": "cbers2stac-a"},
                    {"DomainName": "cbers2stac-b"},
                ]
            },
        )
        with pytest.raises(RuntimeError, match="--stac-domain"):
            find_stac_domain(opensearch)


def test_format_report():
    """Human-readable report."""
    report = format_report(
        ArchiveStats(
            bucket="brazil-eosats",
            region="us-west-2",
            date="2026-12-14",
            objects=1234567,
            size_bytes=2 * 10**12,
            size_by_storage_type={"StandardStorage": 2 * 10**12},
        ),
        StacStats(
            domain="cbers2stac-test",
            region="us-west-2",
            timestamp="2026-12-16 16:04 UTC",
            items=1145627,
        ),
    )
    assert "Objects: 1,234,567" in report
    assert "Size:    2.00 TB (1.82 TiB)" in report
    assert "Items:   1,145,627" in report
    assert format_size(2**40) == "1.10 TB (1.00 TiB)"


def test_main_skip_archive_json(monkeypatch, capsys):
    """main with --skip-archive reads only the STAC figure and prints JSON."""
    stac = StacStats(
        domain="cbers2stac-test",
        region="us-west-2",
        timestamp="2026-12-16 16:04 UTC",
        items=7,
    )

    class FakeSession:  # pylint: disable=too-few-public-methods
        """boto3.Session stand-in."""

        def __init__(self, profile_name=None):
            assert profile_name == "stacprofile"

        @staticmethod
        def client(service, region_name=None):  # pylint: disable=unused-argument
            """Return a fake STS client; others are unused by the fakes."""

            class FakeSts:  # pylint: disable=too-few-public-methods
                """STS stand-in."""

                @staticmethod
                def get_caller_identity():
                    """Caller identity."""
                    return {"Account": "123456789012"}

            return FakeSts() if service == "sts" else object()

    monkeypatch.setattr(archive_stats.boto3, "Session", FakeSession)
    monkeypatch.setattr(archive_stats, "get_stac_stats", lambda *a, **k: stac)
    archive_stats.main(
        [
            "--skip-archive",
            "--stac-profile",
            "stacprofile",
            "--stac-domain",
            "cbers2stac-test",
            "--json",
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert out["archive"] is None
    assert out["stac"]["items"] == 7


def test_main_nothing_to_do():
    """Skipping both figures is an error."""
    with pytest.raises(SystemExit):
        archive_stats.main(["--skip-archive", "--skip-stac"])
