"""api_usage_test

Offline tests: the AWS responses are stubbed, so no LocalStack or AWS account
is needed.
"""

import datetime
import gzip
import io
import json
from collections import Counter
from types import SimpleNamespace

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import ANY, Stubber

from utils import api_usage
from utils.api_usage import (
    ApiResources,
    Networks,
    Period,
    agent_kind,
    collect_report,
    daily_metric,
    describe_error,
    find_resources,
    format_summary,
    run_query,
    search_filters,
    shape_box,
    summarize_access,
    summarize_callers,
    summarize_errors,
    summarize_history,
    summarize_incidents,
    summarize_latency,
    summarize_requests,
    summarize_searches,
)
from utils.api_usage_html import render_html

UTC = datetime.timezone.utc
START = int(datetime.datetime(2026, 12, 1, tzinfo=UTC).timestamp())
TWO_DAYS = Period(START, START + 2 * 86400)

NETWORK_LINES = [
    "198.51.100.0\t198.51.100.255\t64500\tBR\tEXAMPLE-BR\n",
    "203.0.113.0\t203.0.113.127\t64501\tDE\tEXAMPLE-DE\n",
    "203.0.113.128\t203.0.113.255\t0\tNone\tNot routed\n",
    "2001:db8::\t2001:db8::ffff\t64502\tUS\tEXAMPLE-V6\n",
]

TRACEBACK = """[ERROR]\t2026-12-01T10:00:00.000Z\tid-1\tTraceback (most recent call last):
  File "/var/task/es.py", line 50, in inner
    retmsg = func(event, context)
  File "/var/task/es.py", line 531, in process_intersects_filter
    "type": geometry["geometry"]["type"],
KeyError: 'geometry'

"""

QUERY = {
    "query": {
        "bool": {
            "should": [{"match": {"collection": "CBERS4-MUX"}}],
            "filter": [
                {
                    "geo_shape": {
                        "geometry": {
                            "shape": {
                                "type": "envelope",
                                "coordinates": [[-50, -10], [-44, -16]],
                            },
                            "relation": "intersects",
                        }
                    }
                }
            ],
            "must": [
                {"range": {"properties.datetime": {"gte": "2026-11-01", "lte": ".."}}},
                {"match": {"properties.cbers:data_type": "L4"}},
            ],
        }
    },
    "sort": ["id"],
    "from": 0,
    "size": 100,
}


def _client(service):
    """Client with dummy credentials, used only with a Stubber."""
    return boto3.client(
        service,
        region_name="us-west-2",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )


def _query_row(query, request="id-1"):
    """Row of a logged search query."""
    return {
        "@timestamp": "2026-12-01 10:00:00.000",
        "@requestId": request,
        "@message": f"[INFO]\t2026-12-01T10:00:00.000Z\t{request}\t{query}\n",
    }


def _error_row(message, request="id-1", stamp="2026-12-01 10:00:00.000"):
    """Row of a logged traceback."""
    return {"@timestamp": stamp, "@requestId": request, "@message": message}


class FakeLogs:
    """Logs Insights that answers each query with rows chosen by the test."""

    def __init__(self, answer):
        """Receive a function from query arguments to rows."""
        self.answer = answer
        self.calls = []

    def start_query(self, **kwargs):
        """Store the query and return its position as the id."""
        self.calls.append(kwargs)
        return {"queryId": str(len(self.calls) - 1)}

    def get_query_results(self, queryId):  # pylint: disable=invalid-name
        """Return the rows with the structure used by the service."""
        rows = self.answer(self.calls[int(queryId)])
        return {
            "status": "Complete",
            "results": [
                [{"field": key, "value": value} for key, value in row.items()]
                for row in rows
            ],
        }


def _stack_response(names):
    """Response of list_stack_resources."""
    return {
        "StackResourceSummaries": [
            {
                "LogicalResourceId": logical,
                "PhysicalResourceId": physical,
                "ResourceType": kind,
                "LastUpdatedTimestamp": datetime.datetime(2026, 12, 1),
                "ResourceStatus": "CREATE_COMPLETE",
            }
            for logical, physical, kind in names
        ]
    }


STACK = [
    ("stacapi", "abc123", "AWS::ApiGateway::RestApi"),
    ("stacapiStage", "prod", "AWS::ApiGateway::Stage"),
    ("SearchEndpointLambda", "stack-search", "AWS::Lambda::Function"),
    ("LandingEndpointLambda", "stack-landing", "AWS::Lambda::Function"),
]


@pytest.mark.parametrize(
    "stage,access_log",
    [
        ({}, None),
        (
            {
                "accessLogSettings": {
                    "destinationArn": "arn:aws:logs:us-west-2:1:log-group:api-access"
                }
            },
            "api-access",
        ),
    ],
)
def test_find_resources(stage, access_log):
    """test_find_resources"""
    clients = {name: _client(name) for name in ("cloudformation", "apigateway")}
    session = SimpleNamespace(client=clients.get)
    with (
        Stubber(clients["cloudformation"]) as cfn,
        Stubber(clients["apigateway"]) as gateway,
    ):
        cfn.add_response(
            "list_stack_resources", _stack_response(STACK), {"StackName": "stack"}
        )
        gateway.add_response(
            "get_rest_api",
            {"name": "stacapi", "createdDate": datetime.datetime(2024, 2, 5)},
            {"restApiId": "abc123"},
        )
        gateway.add_response(
            "get_stage", stage, {"restApiId": "abc123", "stageName": "prod"}
        )
        res = find_resources(session, "stack")
    assert res.execution_log == "API-Gateway-Execution-Logs_abc123/prod"
    assert res.search_log == "/aws/lambda/stack-search"
    assert res.landing_log == "/aws/lambda/stack-landing"
    assert res.access_log == access_log


def test_find_resources_without_api():
    """test_find_resources_without_api"""
    client = _client("cloudformation")
    with Stubber(client) as cfn:
        cfn.add_response("list_stack_resources", _stack_response(STACK[2:]))
        with pytest.raises(RuntimeError, match="has no RestApi, Stage"):
            find_resources(SimpleNamespace(client=lambda _: client), "stack")


def test_run_query_splits_a_full_result(monkeypatch):
    """A period with too many rows is read in parts that do not overlap"""
    monkeypatch.setattr(api_usage, "ROW_LIMIT", 3)
    events = [0, 1, 2, 5, 6, 9]

    def answer(call):
        found = [ev for ev in events if call["startTime"] <= ev <= call["endTime"]]
        return [{"event": str(ev)} for ev in found[: call["limit"]]]

    rows = run_query(FakeLogs(answer), "group", "query", Period(0, 10))
    assert sorted(int(row["event"]) for row in rows) == events


def test_run_query_reports_a_failure():
    """A query that does not complete is not taken as an empty result"""
    logs = FakeLogs(lambda call: [])
    logs.get_query_results = lambda queryId: {"status": "Timeout", "results": []}
    with pytest.raises(RuntimeError, match="ended as Timeout"):
        run_query(logs, "group", "query", Period(0, 10))


def _refused(message):
    """Function that fails as start_query does for a query it refuses."""

    def start_query(**_):
        error = {"Code": "MalformedQueryException", "Message": message}
        raise ClientError({"Error": error}, "StartQuery")

    return start_query


def test_run_query_before_the_log_group():
    """A period with no logs is empty, other refused queries are errors"""
    logs = FakeLogs(lambda call: [])
    logs.start_query = _refused(
        "Query's end date and time is either before the log groups creation time "
        "or exceeds the log groups log retention settings ([0,96])"
    )
    assert run_query(logs, "group", "query", Period(0, 10)) == []
    logs.start_query = _refused("unexpected symbol found")
    with pytest.raises(ClientError, match="unexpected symbol"):
        run_query(logs, "group", "query", Period(0, 10))


def test_daily_metric():
    """Hourly values are added up by UTC day, whatever their time zone"""
    client = _client("cloudwatch")
    brt = datetime.timezone(datetime.timedelta(hours=-3))
    with Stubber(client) as stub:
        stub.add_response(
            "get_metric_data",
            {
                "MetricDataResults": [
                    {
                        "Timestamps": [
                            datetime.datetime(2026, 12, 1, 23, tzinfo=UTC),
                            datetime.datetime(2026, 12, 1, 22, tzinfo=brt),
                            datetime.datetime(2026, 12, 2, 5, tzinfo=UTC),
                        ],
                        "Values": [1.0, 2.0, 4.0],
                    }
                ]
            },
            {"MetricDataQueries": ANY, "StartTime": ANY, "EndTime": ANY},
        )
        days = daily_metric(client, "stacapi", "Count", TWO_DAYS)
    assert days == {"2026-12-01": 1, "2026-12-02": 6}


def test_networks():
    """test_networks"""
    networks = Networks(NETWORK_LINES)
    assert networks.find("198.51.100.7") == ("EXAMPLE-BR", "BR")
    assert networks.find("203.0.113.127") == ("EXAMPLE-DE", "DE")
    assert networks.find("2001:db8::1") == ("EXAMPLE-V6", "US")
    for address in ("203.0.113.128", "192.0.2.1", "2001:db9::1", "", "x"):
        assert networks.find(address) == ("(unknown)", "")


def _request_row(count, status="200", day="2026-12-01", **flags):
    """Row of REQUESTS_QUERY."""
    row = {"r": "1", "p": "0", "s": "0", "c": "0", **flags}
    return {"day": f"{day} 00:00:00.000", "status": status, "n": str(count), **row}


REQUEST_ROWS = [
    _request_row(50, s="1", p="1"),
    _request_row(5, "400", s="1", p="1"),
    _request_row(2, "504", s="1"),
    _request_row(24, s="1", c="1"),
    _request_row(10, day="2026-12-02"),
    # Status line of a request that started before the period
    _request_row(1, r="0"),
]
METRICS = {
    "Count": Counter({"2026-12-01": 88, "2026-12-02": 10}),
    "4XXError": Counter({"2026-12-01": 12}),
    "5XXError": Counter({"2026-12-01": 2}),
}


def test_summarize_requests():
    """test_summarize_requests"""
    found = summarize_requests(REQUEST_ROWS, METRICS, TWO_DAYS)
    assert (found["total"], found["logged"], found["rejected"]) == (98, 91, 7)
    assert found["canary"] == 24
    # The rejected requests explain the difference in the 4xx
    assert found["4xx"] - found["logged_4xx"] == found["rejected"]
    assert found["5xx"] == found["logged_5xx"] == 2
    assert found["days"] == [
        {
            "day": "2026-12-01",
            "search POST": 55,
            "search GET": 2,
            "canary": 24,
            "rejected": 7,
            "4xx": 12,
            "5xx": 2,
        },
        {"day": "2026-12-02", "landing": 10, "rejected": 0, "4xx": 0, "5xx": 0},
    ]


def test_summarize_history():
    """test_summarize_history"""
    requests = [
        {"day": "2026-11-30 00:00:00.000", "canary": "0", "n": "3"},
        {"day": "2026-12-01 00:00:00.000", "canary": "0", "n": "4"},
        {"day": "2026-12-01 00:00:00.000", "canary": "1", "n": "24"},
        {"day": "2026-12-02 00:00:00.000", "canary": "0", "n": "5"},
    ]
    errors = [{"day": "2026-12-02 00:00:00.000", "status": "504", "n": "2"}]
    assert summarize_history(requests, errors) == [
        {"month": "2026-11", "requests": 3, "canary": 0, "4xx": 0, "5xx": 0},
        {"month": "2026-12", "requests": 9, "canary": 24, "4xx": 0, "5xx": 2},
    ]


CALLER_ROWS = [
    {"agent": "python-requests/2.33.1", "ip": "198.51.100.7", "n": "5"},
    {"agent": "python-requests/2.33.1", "ip": "203.0.113.9", "n": "3"},
    {"agent": "node", "ip": "203.0.113.9", "n": "1"},
    {"ip": "192.0.2.1", "n": "1"},
]


def test_summarize_callers():
    """test_summarize_callers"""
    found = summarize_callers(CALLER_ROWS, Networks(NETWORK_LINES))
    assert (found["requests"], found["addresses"]) == (10, 3)
    assert found["agents"][0] == {
        "agent": "python-requests/2.33.1",
        "kind": "Script or library",
        "requests": 8,
        "addresses": 2,
    }
    assert [(net["network"], net["requests"]) for net in found["networks"]] == [
        ("EXAMPLE-BR", 5),
        ("EXAMPLE-DE", 4),
        ("(unknown)", 1),
    ]
    assert "198.51.100.7" not in json.dumps(found)
    assert not summarize_callers(CALLER_ROWS, None)["networks"]


@pytest.mark.parametrize(
    "agent,kind",
    [
        ("Mozilla/5.0 (X11; Linux x86_64) Firefox/140.0", "Browser"),
        ("Mozilla/5.0 (compatible; Examplebot/1.0; +https://example.com)", "Bot"),
        ("curl/8.7.1", "Script or library"),
        ("Chrome/1 CloudWatchSynthetics/arn:aws:synthetics", "Canary"),
    ],
)
def test_agent_kind(agent, kind):
    """test_agent_kind"""
    assert agent_kind(agent) == kind


def test_summarize_access():
    """test_summarize_access"""
    canary = "Chrome/1 CloudWatchSynthetics/arn:aws:synthetics:us-west-2:123456789012"
    base = {"ip": "198.51.100.7", "status": "200", "n": "2"}
    rows = [
        {**base, "path": "/v100/search", "userAgent": "curl/8.7.1"},
        {**base, "path": "/v100//search/", "userAgent": "curl/8.7.1"},
        {**base, "path": "/prod/search", "userAgent": canary},
        {**base, "path": "/v100/", "userAgent": "curl/8.7.1"},
        {**base, "path": "/v100/collections", "userAgent": "x", "status": "403"},
    ]
    found = summarize_access(rows, [{"first": "2026-12-01 03:04:05.000"}], None)
    assert found["since"] == "2026-12-01 03:04"
    assert found["search"]["requests"] == 6
    assert [agent["requests"] for agent in found["search"]["agents"]] == [4, 2]
    assert found["rejected"] == [
        {"path": "/v100/collections", "status": "403", "requests": 2}
    ]
    assert "123456789012" not in json.dumps(found)


def test_search_filters():
    """test_search_filters"""
    found = search_filters(QUERY)
    assert found["collections"] == {"CBERS4-MUX"}
    assert found["dates"] == {"gte": "2026-11-01", "lte": ".."}
    assert found["others"] == {"cbers:data_type"}
    assert shape_box(found["shape"]) == (-50, -16, -44, -10)


@pytest.mark.parametrize(
    "shape,box",
    [
        (None, None),
        ({"type": "Point", "coordinates": [1, 2]}, (1, 2, 1, 2)),
        (
            {"type": "Polygon", "coordinates": [[[0, 0], [4, 0], [4, 3], [0, 0]]]},
            (0, 0, 4, 3),
        ),
        (
            {
                "type": "GeometryCollection",
                "geometries": [
                    {"type": "Point", "coordinates": [1, 2]},
                    {"type": "Point", "coordinates": [-3, 5]},
                ],
            },
            (-3, 2, 1, 5),
        ),
    ],
)
def test_shape_box(shape, box):
    """test_shape_box"""
    assert shape_box(shape) == box


def test_summarize_searches():
    """test_summarize_searches"""
    no_filter = {"sort": ["id"], "from": 0, "size": 10}
    rows = [_query_row(QUERY), _query_row(no_filter), _query_row("{'cut': [1, ")]
    no_start = {"query": {"range": {"properties.datetime": {"lte": "2026-11-30"}}}}
    years = summarize_searches([_query_row(no_start)])["years"]
    assert [row["name"] for row in years] == ["(no start)"]

    found = summarize_searches(rows)
    assert (found["searches"], found["unreadable"], found["no_area"]) == (2, 1, 1)
    assert found["areas"] == [{"west": -50, "south": -20, "searches": 1}]
    assert {row["name"] for row in found["collections"]} == {"CBERS4-MUX", "(any)"}
    assert {row["name"] for row in found["years"]} == {"2026", "(any date)"}
    assert {row["name"] for row in found["limits"]} == {"100", "10"}


def test_summarize_latency():
    """A request in two periods is one call, with all of its items"""
    rows = [
        {"@requestId": "a", "ms": "400", "hits": "0", "timeouts": "0"},
        {"@requestId": "b", "hits": "60", "timeouts": "0"},
        {"@requestId": "b", "ms": "10000", "hits": "40", "timeouts": "0"},
        {"@requestId": "c", "ms": "55000", "hits": "250", "timeouts": "1"},
    ]
    found = summarize_latency(rows)
    assert (found["calls"], found["timeouts"], found["p50"]) == (3, 1, 10.0)
    assert [(row["items"], row["calls"]) for row in found["by_items"]] == [
        ("0", 1),
        ("1-10", 0),
        ("11-50", 0),
        ("51-100", 1),
        ("over 100", 1),
    ]


def test_describe_error():
    """test_describe_error"""
    assert describe_error(TRACEBACK) == (
        "KeyError: 'geometry'",
        "process_intersects_filter",
        "es.py:531",
    )
    not_caught = (
        "[ERROR] KeyError: 'STAC_BUCKET'\nTraceback (most recent call last):\n"
        '  File "/var/task/code.py", line 27, in handler\n'
        '    static_bucket=os.environ["STAC_BUCKET"],'
    )
    assert describe_error(not_caught) == (
        "KeyError: 'STAC_BUCKET'",
        "handler",
        "code.py:27",
    )


def test_describe_error_removes_the_values():
    """The same error with other values, or another client, is one group"""
    errors = {
        describe_error(
            "[ERROR]\tx\ty\tTraceback (most recent call last):\n"
            f"{module}.exceptions.RequestError: RequestError(400, 'invalid "
            f"longitude {value}; must be between -180.0 and 180.0')"
        )[0]
        for module, value in (("elasticsearch", "-222.66"), ("opensearchpy", "209.1"))
    }
    assert errors == {
        "RequestError: RequestError(400, 'invalid longitude N; must be between N and N')"
    }


def test_summarize_errors():
    """test_summarize_errors"""
    newer = TRACEBACK.replace("line 531", "line 540")
    rows = [
        _error_row(newer, "id-2", "2026-12-02 09:00:00.000"),
        _error_row(TRACEBACK),
    ]
    found = summarize_errors({"search": rows, "landing": []}, [_query_row(QUERY)])
    assert len(found) == 1
    assert (found[0]["count"], found[0]["line"]) == (2, "es.py:540")
    assert found[0]["first"] == "2026-12-01 10:00"
    assert found[0]["last"] == "2026-12-02 09:00"
    assert json.loads(found[0]["sample"]) == QUERY


def test_summarize_incidents():
    """The reason of a failure is preferred to its status"""

    def row(minute, request, text):
        return {
            "@timestamp": f"2026-12-01 10:{minute:02}:00.000",
            "@message": f"({request}) {text}",
        }

    status = "Method completed with status: 504"
    rows = [
        row(0, "a", "Execution failed due to a timeout error"),
        row(0, "a", status),
        row(20, "b", status),
        row(55, "c", "Execution failed due to a timeout error"),
    ]
    found = summarize_incidents(rows)
    assert [(item["first"][-5:], item["requests"]) for item in found] == [
        ("10:00", 2),
        ("10:55", 1),
    ]
    assert found[0]["causes"] == {"a timeout error": 1, status: 1}


def _session(access=False):
    """Session whose clients answer with a small amount of data."""
    answers = {
        api_usage.REQUESTS_QUERY: REQUEST_ROWS,
        api_usage.HISTORY_REQUESTS_QUERY: [
            {"day": "2026-12-01 00:00:00.000", "canary": "0", "n": "57"}
        ],
        api_usage.ERRORS_QUERY: [_error_row(TRACEBACK)],
        api_usage.LANDING_QUERY: CALLER_ROWS,
        api_usage.BACKEND_QUERY: [
            {
                "status": "502",
                "n": "3",
                "first": "2026-12-01 10:00:00.000",
                "last": "2026-12-01 10:05:00.000",
            }
        ],
        api_usage.FAILURES_QUERY: [
            {
                "@timestamp": "2026-12-01 10:00:00.000",
                "@message": "(a) Execution failed due to a timeout error",
            }
        ],
    }
    if access:
        answers[api_usage.ACCESS_QUERY] = [
            {
                "ip": "198.51.100.7",
                "userAgent": "<script>alert(1)</script>",
                "path": "/v100/<b>",
                "status": "403",
                "n": "1",
            },
            {
                "ip": "198.51.100.7",
                "userAgent": "<script>alert(1)</script>",
                "path": "/v100/search",
                "status": "200",
                "n": "1",
            },
        ]

    def answer(call):
        first_day = call["startTime"] == START
        if call["queryString"] == api_usage.SEARCHES_QUERY and first_day:
            return [_query_row(QUERY)]
        if call["queryString"] == api_usage.INVOCATIONS_QUERY and first_day:
            return [{"@requestId": "a", "ms": "400", "hits": "3", "timeouts": "0"}]
        return answers.get(call["queryString"], [])

    pages = [
        {
            "MetricDataResults": [
                {
                    "Timestamps": [datetime.datetime(2026, 12, 1, 5, tzinfo=UTC)],
                    "Values": [98.0],
                }
            ]
        }
    ]
    paginator = SimpleNamespace(paginate=lambda **kwargs: pages)
    clients = {
        "logs": FakeLogs(answer),
        "cloudwatch": SimpleNamespace(get_paginator=lambda name: paginator),
    }
    return SimpleNamespace(client=clients.get)


def _resources(access_log=None):
    """Resources of the stack used in the tests."""
    return ApiResources(
        api_id="abc123",
        api_name="stacapi",
        stage="prod",
        created=datetime.datetime(2024, 2, 5, tzinfo=UTC),
        search_log="search",
        landing_log="landing",
        access_log=access_log,
    )


def test_collect_report():
    """test_collect_report"""
    report = collect_report(_session(), _resources(), TWO_DAYS, None)
    assert (report["start"], report["end"]) == ("2026-12-01 00:00", "2026-12-03 00:00")
    assert report["access"] is None
    assert report["searches"]["searches"] == 1
    assert {group["endpoint"] for group in report["errors"]} == {"search", "landing"}
    summary = format_summary(report)
    assert "Requests: 98 (24 by the canary)" in summary
    assert "1 x KeyError: 'geometry' (process_intersects_filter)" in summary
    html = render_html(report)
    assert "The origin of the search requests is not known" in html
    assert "KeyError: &#x27;geometry&#x27;" in html


def test_collect_report_before_the_access_logs():
    """Access logs that are enabled but have no entries in the period"""
    report = collect_report(_session(), _resources("access"), TWO_DAYS, None)
    assert report["access"] is None
    assert "has no\naccess logs for this period" in render_html(report)


def test_render_html_escapes_the_callers_text():
    """User agents and paths are chosen by anyone who calls the API"""
    report = collect_report(_session(True), _resources("access"), TWO_DAYS, None)
    html = render_html(report)
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "/v100/&lt;b&gt;" in html
    assert "<script>alert" not in html
    assert "/v100/<b>" not in html


def test_render_html_without_requests():
    """test_render_html_without_requests"""
    empty = SimpleNamespace(
        client={
            "logs": FakeLogs(lambda call: []),
            "cloudwatch": SimpleNamespace(
                get_paginator=lambda name: SimpleNamespace(paginate=lambda **kw: [])
            ),
        }.get
    )
    report = collect_report(empty, _resources(), TWO_DAYS, None)
    assert "None in this period." in render_html(report)
    assert "none" in format_summary(report)


@pytest.fixture(name="offline")
def offline_fixture(monkeypatch):
    """Command that uses the small amount of data and no network."""
    listing = gzip.compress("".join(NETWORK_LINES).encode())
    monkeypatch.setattr(
        api_usage.urllib.request, "urlopen", lambda req, timeout: io.BytesIO(listing)
    )
    monkeypatch.setattr(api_usage.boto3, "Session", lambda **kwargs: _session())
    monkeypatch.setattr(api_usage, "find_resources", lambda *args: _resources())


@pytest.mark.usefixtures("offline")
def test_main_html(tmp_path, capsys):
    """test_main_html"""
    output = tmp_path / "report.html"
    # The end is rounded down to the hour
    args = ["--days", "2", "--end", "2026-12-03T00:40", "--output", str(output)]
    api_usage.main(args)
    html = output.read_text(encoding="utf-8")
    assert "2026-12-01 00:00 to 2026-12-03 00:00 UTC" in html
    assert "EXAMPLE-BR" in html
    assert "198.51.100.7" not in html
    assert f"Report written to {output}" in capsys.readouterr().out


@pytest.mark.usefixtures("offline")
def test_main_json(tmp_path, monkeypatch, capsys):
    """The networks are optional, and no file is written"""

    def refuse(req, timeout):
        raise OSError("no route")

    monkeypatch.setattr(api_usage.urllib.request, "urlopen", refuse)
    monkeypatch.chdir(tmp_path)
    api_usage.main(["--days", "2", "--end", "2026-12-03", "--json"])
    captured = capsys.readouterr()
    assert json.loads(captured.out)["requests"]["total"] == 98
    assert "No networks in the report: no route" in captured.err
    assert not list(tmp_path.iterdir())


@pytest.mark.usefixtures("offline")
def test_main_end_in_the_future(capsys):
    """The period never includes hours that have no data yet"""
    before = datetime.datetime.now(UTC)
    api_usage.main(["--days", "2", "--end", "2999-01-01", "--json"])
    end = json.loads(capsys.readouterr().out)["end"]
    found = datetime.datetime.strptime(end, "%Y-%m-%d %H:%M").replace(tzinfo=UTC)
    assert found.minute == 0
    assert found <= datetime.datetime.now(UTC)
    assert found > before - datetime.timedelta(hours=1)


def test_parse_args_days():
    """test_parse_args_days"""
    with pytest.raises(SystemExit):
        api_usage.parse_args(["--days", "0"])
