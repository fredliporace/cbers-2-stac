"""
Report how the STAC API is used and which errors it returns.

Everything is read from CloudWatch, with read-only calls, in the account that
runs the cbers-2-stac stack:

* Metrics: requests, 4xx and 5xx responses counted by API Gateway.
* API Gateway execution logs: method, path and status of each request. They do
  not include the requests that match no method in the API, such as
  ``/collections``. Those are only visible as the difference to the metrics.
* Lambda logs: search queries, durations and tracebacks, and the callers of
  the landing page.
* API Gateway access logs, when they are enabled for the stage: the callers of
  the search endpoint and the paths of the rejected requests.

IP addresses are matched on this machine against a public list of networks,
which is downloaded. They are neither sent to a lookup service nor included in
the report.

Example::

    cb2stac-api-usage --profile default --days 30 --output api-usage.html
"""

import argparse
import ast
import bisect
import datetime
import gzip
import json
import re
import socket
import statistics
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import boto3
from botocore.exceptions import ClientError

try:
    from utils.api_usage_html import render_html
except ModuleNotFoundError:  # run as a script, without the package installed
    from api_usage_html import render_html  # type: ignore[no-redef]

DEFAULT_REGION = "us-west-2"
DEFAULT_STACK = "br-eo-stac-prod"
NETWORKS_URL = "https://iptoasn.com/data/ip2asn-combined.tsv.gz"

DAY = 86400
HOUR = 3600
# Most rows that a Logs Insights query returns
ROW_LIMIT = 10000
QUERY_WORKERS = 8
# 5xx responses closer than this belong to the same incident
INCIDENT_GAP = 30 * 60

CANARY_AGENT = "CloudWatchSynthetics"
UNKNOWN = "(unknown)"

Row = Dict[str, str]

# The canary calls the stage URL, where the path has no base path. All other
# callers use the custom domain, whose base path is part of the logged path.
REQUESTS_QUERY = r"""
filter @message like /HTTP Method: |Method completed with status: /
| parse @message "(*) " as rid
| parse @message "Method completed with status: *" as st
| fields strcontains(@message, "HTTP Method: ") as req,
    strcontains(@message, "HTTP Method: POST") as post,
    strcontains(@message, "/search") as is_search,
    strcontains(@message, "GET, Resource Path: /search") as canary
| stats min(@timestamp) as t, max(req) as r, max(post) as p, max(is_search) as s,
    max(canary) as c, max(st) as status by rid
| stats count(*) as n by datefloor(t, 1d) as day, r, p, s, c, status
"""
HISTORY_REQUESTS_QUERY = r"""
filter @message like /HTTP Method: /
| fields strcontains(@message, "GET, Resource Path: /search") as canary
| stats count(*) as n by bin(1d) as day, canary
"""
HISTORY_ERRORS_QUERY = r"""
filter @message like /Method completed with status: [45]/
| parse @message "Method completed with status: *" as status
| stats count(*) as n by bin(1d) as day, status
"""
FAILURES_QUERY = r"""
fields @timestamp, @message
| filter @message like /Execution failed|Method completed with status: 5/
"""
SEARCHES_QUERY = r"""
fields @timestamp, @requestId, @message
| filter @message like /^\[INFO\].*'size': \d+/
"""
INVOCATIONS_QUERY = r"""
fields strcontains(@message, "<Hit(") as hit,
    strcontains(@message, "Status: timeout") as late
| stats max(@duration) as ms, sum(hit) as hits, sum(late) as timeouts
    by @requestId
"""
ERRORS_QUERY = r"""
fields @timestamp, @requestId, @message
| filter @message like /^\[ERROR\]/
"""
BACKEND_QUERY = r"""
filter @message like /_search \[status:(5|N)/
| parse @message /\[status:(?<status>\S+)/
| stats count(*) as n, min(@timestamp) as first, max(@timestamp) as last
    by status
"""
CRASHES_QUERY = r"""
filter @message like /Runtime exited|Runtime\.OutOfMemory|signal: killed/
| stats count(*) as n
"""
LANDING_QUERY = r"""
filter @message like /'sourceIp': /
| parse @message /'userAgent': '(?<agent>[^']*)'/
| parse @message /'sourceIp': '(?<ip>[^']*)'/
| stats count(*) as n by agent, ip
"""
ACCESS_QUERY = "stats count(*) as n by ip, userAgent, path, status"
ACCESS_START_QUERY = "stats min(@timestamp) as first"


@dataclass
class ApiResources:
    """Names of the stack resources that the report reads."""

    api_id: str
    api_name: str
    stage: str
    created: datetime.datetime
    search_log: str
    landing_log: str
    access_log: Optional[str] = None

    @property
    def execution_log(self) -> str:
        """Log group that API Gateway creates for the stage."""
        return f"API-Gateway-Execution-Logs_{self.api_id}/{self.stage}"


@dataclass
class Period:
    """Time range as epoch seconds, the end is not included."""

    start: int
    end: int

    def split(self, seconds: int) -> List["Period"]:
        """Return consecutive periods of at most this length."""
        return [
            Period(start, min(start + seconds, self.end))
            for start in range(self.start, self.end, seconds)
        ]


def utc(seconds: int) -> datetime.datetime:
    """Return epoch seconds as an UTC datetime."""
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc)


def find_resources(session, stack: str) -> ApiResources:
    """Find the API, its stage and its log groups from the stack's name."""
    names: Dict[str, str] = {}
    paginator = session.client("cloudformation").get_paginator("list_stack_resources")
    for page in paginator.paginate(StackName=stack):
        for res in page["StackResourceSummaries"]:
            for kind in ("RestApi", "Stage"):
                if res["ResourceType"] == f"AWS::ApiGateway::{kind}":
                    names[kind] = res["PhysicalResourceId"]
            if res["ResourceType"] == "AWS::Lambda::Function":
                names[res["LogicalResourceId"]] = res["PhysicalResourceId"]

    needed = ("RestApi", "Stage", "SearchEndpointLambda", "LandingEndpointLambda")
    missing = [name for name in needed if name not in names]
    if missing:
        raise RuntimeError(
            f"Stack {stack} has no {', '.join(missing)}. Check that it was "
            "deployed with STACK_ENABLE_API."
        )

    gateway = session.client("apigateway")
    api = gateway.get_rest_api(restApiId=names["RestApi"])
    stage = gateway.get_stage(restApiId=names["RestApi"], stageName=names["Stage"])
    destination = stage.get("accessLogSettings", {}).get("destinationArn", "")
    return ApiResources(
        api_id=names["RestApi"],
        api_name=api["name"],
        stage=names["Stage"],
        created=api["createdDate"],
        search_log=f"/aws/lambda/{names['SearchEndpointLambda']}",
        landing_log=f"/aws/lambda/{names['LandingEndpointLambda']}",
        access_log=(
            destination.split(":log-group:")[1].removesuffix(":*")
            if ":log-group:" in destination
            else None
        ),
    )


# CloudWatch access


def run_query(logs, group: str, query: str, period: Period) -> List[Row]:
    """
    Run a Logs Insights query and return all its rows.

    A period that fills the row limit is split in two halves, so the rows of
    an aggregation may repeat a key and have to be added up by the caller.
    """
    try:
        query_id = logs.start_query(
            logGroupName=group,
            startTime=period.start,
            # Insights includes the end second
            endTime=period.end - 1,
            queryString=query,
            limit=ROW_LIMIT,
        )["queryId"]
    except ClientError as exc:
        # Insights refuses a period that ends before the log group was created
        # or before the oldest log that it keeps, so there is nothing to read
        if "log groups creation time" in exc.response["Error"]["Message"]:
            return []
        raise
    while True:
        resp = logs.get_query_results(queryId=query_id)
        if resp["status"] not in ("Scheduled", "Running"):
            break
        time.sleep(0.5)
    if resp["status"] != "Complete":
        raise RuntimeError(f"Query on {group} ended as {resp['status']}")

    if len(resp["results"]) >= ROW_LIMIT:
        length = period.end - period.start
        if length < 2:
            raise RuntimeError(f"Too many rows in one second of {group}")
        halves = period.split((length + 1) // 2)
        return [row for half in halves for row in run_query(logs, group, query, half)]
    return [{col["field"]: col["value"] for col in row} for row in resp["results"]]


def run_queries(
    logs, queries: Dict[str, Tuple[str, str, List[Period]]]
) -> Dict[str, List[Row]]:
    """Run named queries, each over one or more periods, at the same time."""
    with ThreadPoolExecutor(QUERY_WORKERS) as pool:
        futures = {
            name: [pool.submit(run_query, logs, group, query, per) for per in periods]
            for name, (group, query, periods) in queries.items()
        }
        return {
            name: [row for future in parts for row in future.result()]
            for name, parts in futures.items()
        }


def daily_metric(cloudwatch, api_name: str, metric: str, period: Period) -> Counter:
    """Return the sum of an API Gateway metric for each UTC day."""
    days: Counter = Counter()
    paginator = cloudwatch.get_paginator("get_metric_data")
    query = {
        "Id": "requests",
        "MetricStat": {
            "Metric": {
                "Namespace": "AWS/ApiGateway",
                "MetricName": metric,
                "Dimensions": [{"Name": "ApiName", "Value": api_name}],
            },
            "Period": HOUR,
            "Stat": "Sum",
        },
    }
    for page in paginator.paginate(
        MetricDataQueries=[query],
        StartTime=utc(period.start),
        EndTime=utc(period.end),
    ):
        for result in page["MetricDataResults"]:
            for stamp, value in zip(result["Timestamps"], result["Values"]):
                day = stamp.astimezone(datetime.timezone.utc).date().isoformat()
                days[day] += int(value)
    return days


# Networks


class Networks:  # pylint: disable=too-few-public-methods
    """Find the network of an address in an IPtoASN list, without a request."""

    def __init__(self, lines: Iterable[str]) -> None:
        """Read tab separated lines: first, last, AS number, country, name."""
        self._ranges: Dict[int, List[Tuple[bytes, bytes, str, str]]] = {4: [], 16: []}
        for line in lines:
            first, last, _, country, name = line.rstrip("\n").split("\t", 4)
            if country != "None":
                start = self._pack(first)
                entry = (start, self._pack(last), name, country)
                self._ranges[len(start)].append(entry)
        for ranges in self._ranges.values():
            ranges.sort()

    @staticmethod
    def _pack(address: str) -> bytes:
        family = socket.AF_INET6 if ":" in address else socket.AF_INET
        return socket.inet_pton(family, address)

    def find(self, address: str) -> Tuple[str, str]:
        """Return the network's name and country code."""
        try:
            packed = self._pack(address)
        except OSError:
            return UNKNOWN, ""
        ranges = self._ranges[len(packed)]
        pos = bisect.bisect_right(ranges, packed, key=lambda entry: entry[0]) - 1
        if pos >= 0 and packed <= ranges[pos][1]:
            return ranges[pos][2], ranges[pos][3]
        return UNKNOWN, ""


def download_networks(url: str = NETWORKS_URL) -> Networks:
    """Download the public list of networks."""
    request = urllib.request.Request(url, headers={"User-Agent": "cb2stac-api-usage"})
    with urllib.request.urlopen(request, timeout=60) as resp:
        text = gzip.decompress(resp.read()).decode("utf-8", errors="replace")
    return Networks(text.splitlines())


# Report sections


def endpoint_name(row: Row) -> str:
    """Return the endpoint of a row of REQUESTS_QUERY."""
    if row["c"] == "1":
        return "canary"
    if row["s"] == "1":
        return "search POST" if row["p"] == "1" else "search GET"
    return "landing"


def summarize_requests(
    rows: List[Row], metrics: Dict[str, Counter], period: Period
) -> Dict[str, Any]:
    """Return requests by day, endpoint and status, next to the metrics."""
    by_day: Dict[str, Counter] = defaultdict(Counter)
    by_status: Counter = Counter()
    for row in rows:
        if row.get("r") != "1":
            # The request itself is before the start of the period
            continue
        endpoint, count = endpoint_name(row), int(row["n"])
        by_day[row["day"][:10]][endpoint] += count
        by_status[(endpoint, row.get("status", UNKNOWN))] += count

    days = []
    first, last = utc(period.start).date(), utc(period.end - 1).date()
    for offset in range((last - first).days + 1):
        day = (first + datetime.timedelta(days=offset)).isoformat()
        logged = sum(by_day[day].values())
        days.append(
            {
                "day": day,
                **by_day[day],
                # The metrics and the logs may put a request that is close to
                # midnight in different days
                "rejected": max(metrics["Count"][day] - logged, 0),
                "4xx": metrics["4XXError"][day],
                "5xx": metrics["5XXError"][day],
            }
        )
    total, logged = metrics["Count"].total(), sum(by_status.values())
    return {
        "total": total,
        "logged": logged,
        "rejected": total - logged,
        "canary": sum(n for (name, _), n in by_status.items() if name == "canary"),
        "4xx": metrics["4XXError"].total(),
        "5xx": metrics["5XXError"].total(),
        "logged_4xx": sum(n for (_, st), n in by_status.items() if st[0] == "4"),
        "logged_5xx": sum(n for (_, st), n in by_status.items() if st[0] == "5"),
        "days": days,
        "by_status": [
            {"endpoint": name, "status": status, "requests": count}
            for (name, status), count in sorted(by_status.items())
        ],
    }


def summarize_history(requests: List[Row], errors: List[Row]) -> List[Dict[str, Any]]:
    """Return the logged requests of each month."""
    months: Dict[str, Counter] = defaultdict(Counter)
    for row in requests:
        kind = "canary" if row["canary"] == "1" else "requests"
        months[row["day"][:7]][kind] += int(row["n"])
    for row in errors:
        months[row["day"][:7]][f"{row['status'][0]}xx"] += int(row["n"])
    keys = ("requests", "canary", "4xx", "5xx")
    return [
        {"month": month, **{key: months[month][key] for key in keys}}
        for month in sorted(months)
    ]


def agent_kind(agent: str) -> str:
    """Return a rough kind for a user agent."""
    if CANARY_AGENT in agent:
        return "Canary"
    if re.search(r"bot\b|crawl|spider|harvest|\+https?:|chatgpt", agent, re.I):
        return "Bot"
    return "Browser" if agent.startswith("Mozilla/") else "Script or library"


def summarize_callers(rows: List[Row], networks: Optional[Networks]) -> Dict[str, Any]:
    """Return requests by user agent and by network, without the addresses."""
    agents: Counter = Counter()
    nets: Counter = Counter()
    agent_ips: Dict[str, Set[str]] = defaultdict(set)
    net_ips: Dict[Tuple[str, str], Set[str]] = defaultdict(set)
    for row in rows:
        agent = row.get("agent") or UNKNOWN
        if CANARY_AGENT in agent:
            # The canary's agent has the account number
            agent = "Canary (CloudWatch Synthetics)"
        address, count = row.get("ip") or "", int(row["n"])
        agents[agent] += count
        agent_ips[agent].add(address)
        if networks:
            net = networks.find(address)
            nets[net] += count
            net_ips[net].add(address)
    return {
        "requests": agents.total(),
        "addresses": len(set().union(*agent_ips.values())),
        "agents": [
            {
                "agent": agent,
                "kind": agent_kind(agent),
                "requests": count,
                "addresses": len(agent_ips[agent]),
            }
            for agent, count in agents.most_common()
        ],
        "networks": [
            {
                "network": net[0],
                "country": net[1],
                "requests": count,
                "addresses": len(net_ips[net]),
            }
            for net, count in nets.most_common()
        ],
    }


def summarize_access(
    rows: List[Row], start: List[Row], networks: Optional[Networks]
) -> Dict[str, Any]:
    """Return the callers of the search endpoint and the rejected paths."""
    search, rejected = [], Counter[Tuple[str, str]]()
    for row in rows:
        path, status = row.get("path", UNKNOWN), row.get("status", UNKNOWN)
        if status == "403":
            # API Gateway's answer to a path or method that is not in the API
            rejected[(path, status)] += int(row["n"])
        elif path.rstrip("/").endswith("/search"):
            search.append({**row, "agent": row.get("userAgent", "")})
    return {
        "since": start[0].get("first", "")[:16] if start else "",
        "search": summarize_callers(search, networks),
        "rejected": [
            {"path": path, "status": status, "requests": count}
            for (path, status), count in rejected.most_common()
        ],
    }


def parse_search(message: str) -> Optional[Dict[str, Any]]:
    """Return the query that the search lambda logs as a Python dict."""
    try:
        query = ast.literal_eval(message.split("\t", 3)[3].strip())
    except (IndexError, SyntaxError, ValueError):
        return None
    return query if isinstance(query, dict) else None


def search_filters(query: Any) -> Dict[str, Any]:
    """Return the collections, shape, dates and other filters of a query."""
    found: Dict[str, Any] = {
        "collections": set(),
        "shape": None,
        "dates": {},
        "others": set(),
    }
    pending = [query]
    while pending:
        node = pending.pop()
        if isinstance(node, list):
            pending.extend(node)
        if not isinstance(node, dict):
            continue
        for key, value in node.items():
            if key in ("match", "range"):
                add_filter(found, value)
            elif key == "geo_shape":
                found["shape"] = value["geometry"]["shape"]
            else:
                pending.append(value)
    return found


def add_filter(found: Dict[str, Any], clause: Dict[str, Any]) -> None:
    """Add the fields of a match or range clause to the filters found."""
    for name, value in clause.items():
        if name == "collection":
            found["collections"].add(str(value))
        elif name == "properties.datetime" and isinstance(value, dict):
            found["dates"].update(value)
        else:
            found["others"].add(name.removeprefix("properties."))


def shape_box(shape: Optional[dict]) -> Optional[Tuple[float, float, float, float]]:
    """Return west, south, east and north of a shape, None if there is none."""
    points: List[Tuple[float, float]] = []

    def visit(node: Any) -> None:
        if not isinstance(node, list):
            return
        if len(node) >= 2 and all(isinstance(num, (int, float)) for num in node[:2]):
            points.append((node[0], node[1]))
        else:
            for item in node:
                visit(item)

    for part in (shape or {}).get("geometries", [shape or {}]):
        visit(part.get("coordinates"))
    if not points:
        return None
    lons, lats = zip(*points)
    return min(lons), min(lats), max(lons), max(lats)


def summarize_searches(rows: List[Row]) -> Dict[str, Any]:
    """Return the collections, areas, dates and page sizes searched."""
    counts: Dict[str, Counter] = defaultdict(Counter)
    parsed = 0
    for row in rows:
        query = parse_search(row["@message"])
        if query is None:
            continue
        parsed += 1
        filters = search_filters(query)
        counts["collections"].update(filters["collections"] or ["(any)"])
        counts["filters"].update(filters["others"])
        counts["limits"][query.get("size", 0)] += 1
        if filters["dates"]:
            start = filters["dates"].get("gte")
            # An interval such as "../2026-11-30T23:59:59Z" has no start
            counts["years"][str(start)[:4] if start else "(no start)"] += 1
        else:
            counts["years"]["(any date)"] += 1
        box = shape_box(filters["shape"])
        if box is None or box[2] - box[0] >= 180:
            counts["areas"]["wide"] += 1
        else:
            cell_lon = min(int(((box[0] + box[2]) / 2 + 180) // 10), 35)
            cell_lat = min(int(((box[1] + box[3]) / 2 + 90) // 10), 17)
            counts["areas"][(cell_lon * 10 - 180, cell_lat * 10 - 90)] += 1
    wide = counts["areas"].pop("wide", 0)

    def ranked(name: str) -> List[Dict[str, Any]]:
        return [
            {"name": str(value), "searches": count}
            for value, count in counts[name].most_common()
        ]

    return {
        "searches": parsed,
        "unreadable": len(rows) - parsed,
        "collections": ranked("collections"),
        "filters": ranked("filters"),
        "limits": ranked("limits"),
        "years": ranked("years"),
        "no_area": wide,
        "areas": [
            {"west": cell[0], "south": cell[1], "searches": count}
            for cell, count in counts["areas"].most_common()
        ],
    }


def summarize_latency(rows: List[Row]) -> Dict[str, Any]:
    """Return the search duration by the number of items returned."""
    calls: Dict[str, List[float]] = defaultdict(lambda: [0, 0])
    timeouts = 0
    for row in rows:
        # A request that is split between two periods has one row in each
        call = calls[row.get("@requestId", "")]
        call[0] = max(call[0], float(row.get("ms", 0)))
        call[1] += float(row.get("hits", 0))
        timeouts += int(float(row.get("timeouts", 0)))

    buckets: List[Tuple[str, float]] = [
        ("0", 0),
        ("1-10", 10),
        ("11-50", 50),
        ("51-100", 100),
        ("over 100", float("inf")),
    ]
    groups: Dict[str, List[float]] = {name: [] for name, _ in buckets}
    for duration, hits in calls.values():
        if duration:
            name = next(name for name, most in buckets if hits <= most)
            groups[name].append(duration)
    everything = [duration for group in groups.values() for duration in group]
    return {
        **duration_stats(everything),
        "timeouts": timeouts,
        "by_items": [
            {"items": name, **duration_stats(group)} for name, group in groups.items()
        ],
    }


def duration_stats(durations: List[float]) -> Dict[str, Any]:
    """Return the count, median and 95th percentile, in seconds."""
    if len(durations) < 2:
        only = round(durations[0] / 1000, 2) if durations else None
        return {"calls": len(durations), "p50": only, "p95": only}
    cuts = statistics.quantiles(durations, n=100, method="inclusive")
    return {
        "calls": len(durations),
        "p50": round(cuts[49] / 1000, 2),
        "p95": round(cuts[94] / 1000, 2),
    }


def describe_error(message: str) -> Tuple[str, str, str]:
    """
    Return the exception, the function and the line of a logged traceback.

    The values in the exception's message are removed, so the same error with
    other values is the same exception. The function is the last one of this
    project in the traceback.
    """
    body = message.split("\t", 3)[-1].strip()
    lines = body.splitlines()
    # An exception that the handler did not catch is logged before its traceback
    is_first = "Traceback" in body and not lines[0].startswith("Traceback")
    error = lines[0].removeprefix("[ERROR] ") if is_first else lines[-1]
    error = re.sub(r"^(?:\w+\.)+(?=\w+)", "", error.strip())
    error = re.sub(r"\[[^\]]*\]", "[..]", error)
    error = re.sub(r"(?<!Error\()-?\b\d+(?:\.\d+)?\b", "N", error)
    error = re.sub(r"\\r|\\n|\s+|<[^>]+>", " ", error)
    error = re.sub(r" {2,}", " ", error)
    frames = re.findall(
        r'File "[^"]*?((?:cbers2stac/[\w/]+|/es|/code)\.py)", line (\d+), in (\w+)',
        body,
    )
    path, line, function = frames[-1] if frames else (UNKNOWN, "", UNKNOWN)
    return error[:160], function, f"{path.removeprefix('/')}:{line}"


def summarize_errors(sources: Dict[str, List[Row]], searches: List[Row]) -> List[Dict]:
    """Group the tracebacks of the lambdas by exception and function."""
    queries = {row.get("@requestId"): row["@message"] for row in searches}
    groups: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for source, rows in sources.items():
        for row in sorted(rows, key=lambda row: row["@timestamp"]):
            error, function, line = describe_error(row["@message"])
            group = groups.setdefault(
                (source, error, function),
                {"count": 0, "first": row["@timestamp"][:16], "sample": ""},
            )
            group["count"] += 1
            # The newest line, since the code moves between deploys
            group.update(last=row["@timestamp"][:16], line=line)
            query = parse_search(queries.get(row.get("@requestId"), ""))
            if query:
                group["sample"] = json.dumps(query, default=str)[:600]
    return sorted(
        (
            {"endpoint": key[0], "error": key[1], "function": key[2], **group}
            for key, group in groups.items()
        ),
        key=lambda group: -group["count"],
    )


def summarize_incidents(rows: List[Row]) -> List[Dict[str, Any]]:
    """Group the 5xx responses that are close in time, with their causes."""
    failures: Dict[str, Tuple[str, str]] = {}
    for row in sorted(rows, key=lambda row: row["@timestamp"]):
        match = re.match(r"\((\S+)\) (.*)", row["@message"].strip())
        if not match:
            continue
        request, text = match.groups()
        cause = text.removeprefix("Execution failed due to ").strip()
        # The status is only used if API Gateway logged no reason
        if request not in failures or not text.startswith("Method completed"):
            failures[request] = (row["@timestamp"], cause)

    incidents: List[Dict[str, Any]] = []
    last: Optional[datetime.datetime] = None
    for stamp, cause in sorted(failures.values()):
        when = datetime.datetime.fromisoformat(stamp)
        if last is None or (when - last).total_seconds() > INCIDENT_GAP:
            incidents.append({"first": stamp[:16], "requests": 0, "causes": Counter()})
        last = when
        incidents[-1]["last"] = stamp[:16]
        incidents[-1]["requests"] += 1
        incidents[-1]["causes"][cause] += 1
    return incidents


def summarize_backend(rows: List[Row]) -> List[Dict[str, Any]]:
    """Return the failed OpenSearch calls by status."""
    statuses: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        first, last = row["first"][:16], row["last"][:16]
        item = statuses.setdefault(
            row["status"], {"calls": 0, "first": first, "last": last}
        )
        item["calls"] += int(row["n"])
        item["first"] = min(item["first"], first)
        item["last"] = max(item["last"], last)
    return [{"status": status, **item} for status, item in sorted(statuses.items())]


def collect_report(
    session, res: ApiResources, period: Period, networks: Optional[Networks]
) -> Dict[str, Any]:
    """Read all the data and return the report as plain values."""
    whole, days = [period], period.split(DAY)
    history = [Period(int(res.created.timestamp()), period.end)]
    queries = {
        "requests": (res.execution_log, REQUESTS_QUERY, whole),
        "history": (res.execution_log, HISTORY_REQUESTS_QUERY, history),
        "history_errors": (res.execution_log, HISTORY_ERRORS_QUERY, history),
        "failures": (res.execution_log, FAILURES_QUERY, whole),
        "searches": (res.search_log, SEARCHES_QUERY, days),
        "invocations": (res.search_log, INVOCATIONS_QUERY, days),
        "search_errors": (res.search_log, ERRORS_QUERY, whole),
        "landing_errors": (res.landing_log, ERRORS_QUERY, whole),
        "backend": (res.search_log, BACKEND_QUERY, whole),
        "crashes": (res.search_log, CRASHES_QUERY, whole),
        "landing": (res.landing_log, LANDING_QUERY, whole),
    }
    if res.access_log:
        queries["access"] = (res.access_log, ACCESS_QUERY, whole)
        queries["access_start"] = (res.access_log, ACCESS_START_QUERY, whole)
    rows = run_queries(session.client("logs"), queries)
    cloudwatch = session.client("cloudwatch")
    metrics = {
        name: daily_metric(cloudwatch, res.api_name, name, period)
        for name in ("Count", "4XXError", "5XXError")
    }
    errors = {"search": rows["search_errors"], "landing": rows["landing_errors"]}
    return {
        "api": res.api_name,
        "stage": res.stage,
        "start": utc(period.start).strftime("%Y-%m-%d %H:%M"),
        "end": utc(period.end).strftime("%Y-%m-%d %H:%M"),
        "requests": summarize_requests(rows["requests"], metrics, period),
        "history": summarize_history(rows["history"], rows["history_errors"]),
        "landing_callers": summarize_callers(rows["landing"], networks),
        "access": (
            summarize_access(rows["access"], rows["access_start"], networks)
            if rows.get("access")
            else None
        ),
        "searches": summarize_searches(rows["searches"]),
        "latency": summarize_latency(rows["invocations"]),
        "errors": summarize_errors(errors, rows["searches"]),
        "incidents": summarize_incidents(rows["failures"]),
        "backend": summarize_backend(rows["backend"]),
        "crashes": sum(int(row["n"]) for row in rows["crashes"]),
    }


# Command line


def format_summary(report: Dict[str, Any]) -> str:
    """Return the main figures as text."""
    requests, latency = report["requests"], report["latency"]
    lines = [
        f"API {report['api']}, {report['start']} to {report['end']} UTC",
        f"  Requests: {requests['total']:,} ({requests['canary']:,} by the canary)",
        f"  4xx: {requests['4xx']:,}, 5xx: {requests['5xx']:,}",
        f"  Rejected by API Gateway, only in the metrics: {requests['rejected']:,}",
        f"  Search duration: median {latency['p50']} s, 95% within {latency['p95']} s",
        "  Errors in the lambdas:",
    ]
    for group in report["errors"][:10]:
        lines.append(f"    {group['count']:,} x {group['error']} ({group['function']})")
    if not report["errors"]:
        lines.append("    none")
    return "\n".join(lines)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Report the usage and the errors of the STAC API from its "
        "CloudWatch metrics and logs."
    )
    parser.add_argument(
        "--profile",
        help="AWS profile for the account that runs the cbers-2-stac stack. "
        "Default credentials if omitted.",
    )
    parser.add_argument("--region", default=DEFAULT_REGION)
    parser.add_argument(
        "--stack", default=DEFAULT_STACK, help="Stack name (default: %(default)s)"
    )
    parser.add_argument(
        "--days", type=int, default=30, help="Length in days (default: %(default)s)"
    )
    parser.add_argument(
        "--end",
        type=datetime.datetime.fromisoformat,
        help="End of the period in UTC, such as 2026-12-23T13:00, rounded down "
        "to the hour. Now if omitted or later than now.",
    )
    parser.add_argument(
        "--output",
        default="api-usage.html",
        help="HTML file to write (default: %(default)s)",
    )
    parser.add_argument(
        "--json", action="store_true", help="Print JSON and write no HTML file"
    )
    parser.add_argument(
        "--skip-networks",
        action="store_true",
        help="Do not download the public list of networks",
    )
    args = parser.parse_args(argv)
    if args.days < 1:
        parser.error("--days must be at least 1")
    return args


def main(argv: Optional[List[str]] = None) -> None:
    """Entry point."""
    args = parse_args(argv)
    now = datetime.datetime.now(datetime.timezone.utc)
    end = args.end or now
    if end.tzinfo is None:
        end = end.replace(tzinfo=datetime.timezone.utc)
    # The metrics are hourly, so the logs must cover the same whole hours
    stop = int(min(end, now).timestamp()) // HOUR * HOUR
    period = Period(stop - args.days * DAY, stop)

    networks = None
    if not args.skip_networks:
        try:
            networks = download_networks()
        except OSError as exc:
            print(f"No networks in the report: {exc}", file=sys.stderr)

    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    resources = find_resources(session, args.stack)
    report = collect_report(session, resources, period, networks)
    if args.json:
        print(json.dumps(report, indent=2))
        return
    with open(args.output, "w", encoding="utf-8") as output:
        output.write(render_html(report))
    print(format_summary(report))
    print(f"Report written to {args.output}")


if __name__ == "__main__":
    main()
