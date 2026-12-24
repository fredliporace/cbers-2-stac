"""search_errors_test"""

import json
import logging
from typing import Any, Dict

import pytest
from opensearchpy import exceptions

from cbers2stac.elasticsearch import es

UNAVAILABLE = "The search service is unavailable, try again later"
SERVER_ERROR = "Internal server error"


@pytest.fixture(name="search_env")
def fixture_search_env(monkeypatch):
    """Environment for the search lambda, no server listens at the endpoint"""
    monkeypatch.setenv("ES_ENDPOINT", "http://localhost:1")
    monkeypatch.setenv("ES_SSL", "NO")
    monkeypatch.delenv("ES_PORT", raising=False)


def search(body: str) -> Dict[str, Any]:
    """Response of the search lambda for a POST request"""
    return es.stac_search_endpoint_handler({"httpMethod": "POST", "body": body}, None)


def check_error(response: Dict[str, Any], status: str) -> str:
    """Check the status and the format of an error, return its message"""
    assert response["statusCode"] == status, response["body"]
    assert response["headers"]["Content-Type"] == "application/json"
    body = json.loads(response["body"])
    assert list(body) == ["error"]
    return body["error"]


@pytest.mark.parametrize(
    "excp,status,message",
    [
        (es.InvalidRequestError("bad bbox"), "400", "bad bbox"),
        (
            exceptions.RequestError(400, "parsing_exception", {}),
            "400",
            "RequestError(400, 'parsing_exception')",
        ),
        (exceptions.TransportError(429, "too_many_requests", {}), "503", UNAVAILABLE),
        (exceptions.TransportError(502, "Bad Gateway", {}), "503", UNAVAILABLE),
        (exceptions.TransportError(503, "Service Unavailable", {}), "503", UNAVAILABLE),
        (exceptions.ConnectionError("N/A", "refused", OSError()), "503", UNAVAILABLE),
        (
            exceptions.ConnectionTimeout("TIMEOUT", "timeout", OSError()),
            "503",
            UNAVAILABLE,
        ),
        # OpenSearch answers, but the failure is not in the request
        (
            exceptions.TransportError(500, "null_pointer_exception", {}),
            "500",
            SERVER_ERROR,
        ),
        (exceptions.AuthorizationException(403, "forbidden", {}), "500", SERVER_ERROR),
        (
            exceptions.NotFoundError(404, "index_not_found_exception", {}),
            "500",
            SERVER_ERROR,
        ),
        # Exceptions that a bug can raise
        (KeyError("coordinates"), "500", SERVER_ERROR),
        (AssertionError("secret"), "500", SERVER_ERROR),
        (ValueError("secret"), "500", SERVER_ERROR),
    ],
)
def test_error_status(caplog, excp, status, message):
    """The status depends on the exception, the traceback is always logged"""

    @es.api_gw_lambda_integration
    def handler(_event, _context):
        raise excp

    with caplog.at_level(logging.ERROR):
        response = handler({}, None)
    assert check_error(response, status) == message
    assert "Traceback" in caplog.text
    assert type(excp).__name__ in caplog.text


@pytest.mark.parametrize(
    "body,message",
    [
        ('{"limit": ', "The request body is not valid JSON"),
        ("[]", "The request body must be a JSON object"),
        ('{"limit": "ten"}', "limit must be an integer"),
        ('{"limit": null}', "limit must be an integer"),
        ('{"limit": 1e999}', "limit must be an integer"),
        ('{"limit": -1}', "limit must be at least 0"),
        ('{"page": 0}', "page must be at least 1"),
        ('{"bbox": [1, 2, 3]}', "bbox must have 4 numbers"),
        ('{"bbox": 1}', "bbox must have 4 numbers"),
        ('{"bbox": ["a", 1, "b", 2]}', "bbox must have 4 numbers"),
        ('{"bbox": [160, -55, -170, -25]}', "First lon corner is not western"),
        ('{"datetime": "2026/2027/2028"}', "Can't parse 2026/2027/2028"),
        ('{"datetime": 2026}', "datetime must be a string"),
        ('{"collections": 1}', "collections must be a list"),
        ('{"ids": 1}', "ids must be a list"),
        ('{"intersects": "POINT(1 1)"}', "intersects must be a GeoJSON geometry"),
        (
            '{"intersects": {"type": "Feature", "geometry": null}}',
            "intersects must be a GeoJSON geometry",
        ),
        ('{"query": [1]}', "query must be a JSON object"),
        ('{"query": {"path": 90}}', "Query prop must be a dictionary"),
        ('{"query": {"path": {"like": 9}}}', "like is not a supported operator"),
        ('{"query": {"path": {"contains": 9}}}', "contains requires a string"),
    ],
)
@pytest.mark.usefixtures("search_env")
def test_invalid_post(body, message):
    """Invalid requests are rejected before the search, with the reason"""
    assert check_error(search(body), "400").startswith(message)


@pytest.mark.parametrize(
    "params,message",
    [
        ({"limit": "ten"}, "limit must be an integer"),
        ({"page": "0"}, "page must be at least 1"),
        ({"bbox": "1,2,3"}, "bbox must have 4 numbers"),
        ({"bbox": "a,b,c,d"}, "bbox must have 4 numbers"),
        ({"query": "{"}, "query is not valid JSON"),
        ({"query": "[1]"}, "query must be a JSON object"),
    ],
)
@pytest.mark.usefixtures("search_env")
def test_invalid_get(params, message):
    """Same as test_invalid_post for the GET parameters"""
    event = {"httpMethod": "GET", "queryStringParameters": params}
    response = es.stac_search_endpoint_handler(event, None)
    assert check_error(response, "400").startswith(message)


@pytest.mark.usefixtures("search_env")
def test_opensearch_not_reached():
    """The connection to OpenSearch is refused"""
    message = check_error(search('{"limit": 1}'), "503")
    assert message == UNAVAILABLE


@pytest.mark.usefixtures("search_env")
def test_server_error(monkeypatch):
    """A bug while processing a valid request"""
    monkeypatch.setattr(es, "process_ids_filter", lambda: None)
    message = check_error(search('{"ids": ["A"]}'), "500")
    assert message == SERVER_ERROR
