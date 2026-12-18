"""
Print the archive and STAC catalog figures.

Two figures are read from CloudWatch, so no object listing or search query is
needed and the script runs in seconds:

* The archive bucket's object count and total size, from the S3 daily storage
  metrics (``NumberOfObjects`` and ``BucketSizeBytes`` in ``AWS/S3``). These
  are read in the account that owns the bucket, which for ``brazil-eosats`` is
  the AWS Open Data account, so it needs that account's credentials.
* The STAC item count, from the OpenSearch domain's ``SearchableDocuments``
  metric (``AWS/ES``), read in the account that runs the cbers-2-stac stack.

S3 publishes storage metrics once a day, usually one or two days behind, so the
archive figures carry the date of the newest daily value. ``SearchableDocuments``
counts every document in the domain; the STAC index holds nearly all of them.

Example::

    cb2stac-archive-stats --archive-profile opendata --stac-profile default
"""

import argparse
import datetime
import json
import sys
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional

import boto3

DEFAULT_ARCHIVE_BUCKET = "brazil-eosats"
DEFAULT_REGION = "us-west-2"
DEFAULT_DOMAIN_PREFIX = "cbers2stac"

S3_DAY = 86400
S3_LOOKBACK_DAYS = 7
ES_PERIOD = 3600
ES_LOOKBACK_HOURS = 24


@dataclass
class ArchiveStats:
    """Object count and size of the archive bucket for one day."""

    bucket: str
    region: str
    date: str
    objects: int
    size_bytes: int
    size_by_storage_type: Dict[str, int] = field(default_factory=dict)


@dataclass
class StacStats:
    """Number of items in the STAC search domain."""

    domain: str
    region: str
    timestamp: str
    items: int


def _datapoints(  # pylint: disable=too-many-arguments, too-many-positional-arguments
    cloudwatch,
    namespace: str,
    metric: str,
    dimensions: List[Dict[str, str]],
    start: datetime.datetime,
    end: datetime.datetime,
    period: int,
    statistic: str,
) -> Dict[datetime.datetime, float]:
    """Return a metric's datapoints as a timestamp to value dict."""
    resp = cloudwatch.get_metric_statistics(
        Namespace=namespace,
        MetricName=metric,
        Dimensions=dimensions,
        StartTime=start,
        EndTime=end,
        Period=period,
        Statistics=[statistic],
    )
    return {point["Timestamp"]: point[statistic] for point in resp["Datapoints"]}


def s3_storage_types(cloudwatch, bucket: str) -> List[str]:
    """
    Return the storage types that have a ``BucketSizeBytes`` metric.

    S3 publishes one size metric per storage class in use, such as
    ``StandardStorage`` or ``IntelligentTieringFAStorage``.
    """
    types = set()
    paginator = cloudwatch.get_paginator("list_metrics")
    for page in paginator.paginate(
        Namespace="AWS/S3",
        MetricName="BucketSizeBytes",
        Dimensions=[{"Name": "BucketName", "Value": bucket}],
    ):
        for metric in page["Metrics"]:
            for dim in metric["Dimensions"]:
                if dim["Name"] == "StorageType":
                    types.add(dim["Value"])
    return sorted(types)


def get_archive_stats(
    cloudwatch,
    bucket: str,
    region: str,
    now: Optional[datetime.datetime] = None,
) -> ArchiveStats:
    """
    Read the newest daily object count and size of ``bucket``.

    The size is the sum of ``BucketSizeBytes`` over every storage type on the
    same day as the newest ``NumberOfObjects`` value.
    """
    now = now or datetime.datetime.now(datetime.timezone.utc)
    start = now - datetime.timedelta(days=S3_LOOKBACK_DAYS)

    objects = _datapoints(
        cloudwatch,
        "AWS/S3",
        "NumberOfObjects",
        [
            {"Name": "BucketName", "Value": bucket},
            {"Name": "StorageType", "Value": "AllStorageTypes"},
        ],
        start,
        now,
        S3_DAY,
        "Average",
    )
    if not objects:
        raise RuntimeError(
            f"No NumberOfObjects datapoints for bucket {bucket} in {region} "
            f"over the last {S3_LOOKBACK_DAYS} days. Check the credentials "
            "belong to the account that owns the bucket."
        )
    day = max(objects)

    sizes: Dict[str, int] = {}
    for storage_type in s3_storage_types(cloudwatch, bucket):
        points = _datapoints(
            cloudwatch,
            "AWS/S3",
            "BucketSizeBytes",
            [
                {"Name": "BucketName", "Value": bucket},
                {"Name": "StorageType", "Value": storage_type},
            ],
            start,
            now,
            S3_DAY,
            "Average",
        )
        if day in points:
            sizes[storage_type] = int(points[day])

    return ArchiveStats(
        bucket=bucket,
        region=region,
        date=day.date().isoformat(),
        objects=int(objects[day]),
        size_bytes=sum(sizes.values()),
        size_by_storage_type=sizes,
    )


def find_stac_domain(opensearch, prefix: str = DEFAULT_DOMAIN_PREFIX) -> str:
    """Return the name of the only OpenSearch domain whose name starts with prefix."""
    names = [
        dom["DomainName"]
        for dom in opensearch.list_domain_names()["DomainNames"]
        if dom["DomainName"].startswith(prefix)
    ]
    if len(names) != 1:
        raise RuntimeError(
            f"Expected one OpenSearch domain starting with '{prefix}', found "
            f"{names or 'none'}. Use --stac-domain to choose one."
        )
    return names[0]


def get_stac_stats(  # pylint: disable=too-many-arguments, too-many-positional-arguments
    cloudwatch,
    domain: str,
    account_id: str,
    region: str,
    now: Optional[datetime.datetime] = None,
) -> StacStats:
    """
    Read the newest ``SearchableDocuments`` value of the STAC domain.

    The hourly ``Maximum`` is used because the metric sometimes reports a
    zero sample while nodes are being polled.
    """
    now = now or datetime.datetime.now(datetime.timezone.utc)
    points = _datapoints(
        cloudwatch,
        "AWS/ES",
        "SearchableDocuments",
        [
            {"Name": "DomainName", "Value": domain},
            {"Name": "ClientId", "Value": account_id},
        ],
        now - datetime.timedelta(hours=ES_LOOKBACK_HOURS),
        now,
        ES_PERIOD,
        "Maximum",
    )
    if not points:
        raise RuntimeError(
            f"No SearchableDocuments datapoints for domain {domain} in {region} "
            f"over the last {ES_LOOKBACK_HOURS} hours."
        )
    newest = max(points)
    return StacStats(
        domain=domain,
        region=region,
        timestamp=newest.strftime("%Y-%m-%d %H:%M UTC"),
        items=int(points[newest]),
    )


def format_size(size_bytes: int) -> str:
    """Return a size in decimal TB with the binary TiB value alongside."""
    return f"{size_bytes / 1e12:,.2f} TB ({size_bytes / 2**40:,.2f} TiB)"


def format_report(archive: Optional[ArchiveStats], stac: Optional[StacStats]) -> str:
    """Return the human-readable report."""
    lines = []
    if archive is not None:
        lines += [
            f"Archive s3://{archive.bucket} ({archive.region}), "
            f"S3 daily metrics for {archive.date}",
            f"  Objects: {archive.objects:,}",
            f"  Size:    {format_size(archive.size_bytes)}",
        ]
        for storage_type, size in sorted(archive.size_by_storage_type.items()):
            lines.append(f"    {storage_type}: {format_size(size)}")
    if stac is not None:
        lines += [
            f"STAC domain {stac.domain} ({stac.region}), at {stac.timestamp}",
            f"  Items:   {stac.items:,}",
        ]
    return "\n".join(lines)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description=(
            "Print the archive bucket's object count and size and the STAC "
            "item count, read from CloudWatch."
        )
    )
    parser.add_argument(
        "--archive-profile",
        help="AWS profile for the account that owns the archive bucket "
        "(the Open Data account). Default credentials if omitted.",
    )
    parser.add_argument("--archive-bucket", default=DEFAULT_ARCHIVE_BUCKET)
    parser.add_argument("--archive-region", default=DEFAULT_REGION)
    parser.add_argument(
        "--stac-profile",
        help="AWS profile for the account that runs the cbers-2-stac stack. "
        "Default credentials if omitted.",
    )
    parser.add_argument("--stac-region", default=DEFAULT_REGION)
    parser.add_argument(
        "--stac-domain",
        help="OpenSearch domain name. If omitted, the only domain whose name "
        f"starts with '{DEFAULT_DOMAIN_PREFIX}' is used.",
    )
    parser.add_argument(
        "--skip-archive", action="store_true", help="Do not read the archive bucket"
    )
    parser.add_argument(
        "--skip-stac", action="store_true", help="Do not read the STAC item count"
    )
    parser.add_argument("--json", action="store_true", help="Print JSON")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> None:
    """Entry point."""
    args = parse_args(argv)
    if args.skip_archive and args.skip_stac:
        sys.exit("Nothing to do: both --skip-archive and --skip-stac given.")

    archive = None
    if not args.skip_archive:
        session = boto3.Session(profile_name=args.archive_profile)
        archive = get_archive_stats(
            session.client("cloudwatch", region_name=args.archive_region),
            bucket=args.archive_bucket,
            region=args.archive_region,
        )

    stac = None
    if not args.skip_stac:
        session = boto3.Session(profile_name=args.stac_profile)
        domain = args.stac_domain or find_stac_domain(
            session.client("opensearch", region_name=args.stac_region)
        )
        account_id = session.client("sts").get_caller_identity()["Account"]
        stac = get_stac_stats(
            session.client("cloudwatch", region_name=args.stac_region),
            domain=domain,
            account_id=account_id,
            region=args.stac_region,
        )

    if args.json:
        report: Dict[str, Any] = {
            "archive": asdict(archive) if archive else None,
            "stac": asdict(stac) if stac else None,
        }
        print(json.dumps(report, indent=2))
    else:
        print(format_report(archive, stac))


if __name__ == "__main__":
    main()
