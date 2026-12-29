"""search_timeout_test"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from opensearchpy.exceptions import ConnectionTimeout

from cbers2stac.elasticsearch import es

# API Gateway answers with status 504 after this time, in seconds
API_GATEWAY_TIMEOUT = 29

SEARCH_RESPONSE = {
    "hits": {
        "total": {"value": 1, "relation": "eq"},
        "hits": [{"_index": "stac", "_id": "A", "_source": {"id": "A"}}],
    }
}


class StallingHandler(BaseHTTPRequestHandler):
    """Fails or does not answer the first requests"""

    def do_POST(self):  # pylint: disable=invalid-name
        """Used by the client for the searches and for the bulk operations"""
        self.rfile.read(int(self.headers["Content-Length"]))
        self.server.requests += 1
        if self.server.requests <= self.server.stalls:
            self.server.finished.wait(timeout=30)
            return
        if self.server.requests <= self.server.failures:
            self.send_error(503)
            return
        body = json.dumps(SEARCH_RESPONSE).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture(name="opensearch")
def fixture_opensearch(monkeypatch):
    """
    Server that takes the place of OpenSearch for the lambdas. Set its stalls
    attribute to the number of requests that it leaves without an answer, or
    failures to the number of requests that it answers with status 503.
    """
    server = ThreadingHTTPServer(("127.0.0.1", 0), StallingHandler)
    server.requests = 0
    server.stalls = 0
    server.failures = 0
    server.finished = threading.Event()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("ES_ENDPOINT", "127.0.0.1")
    monkeypatch.setenv("ES_PORT", str(server.server_port))
    monkeypatch.setenv("ES_SSL", "NO")
    # The test does not need to wait for the actual timeouts
    monkeypatch.setitem(es.SEARCH_CLIENT_OPTIONS, "timeout", (1, 0.5))
    yield server
    server.finished.set()
    server.shutdown()
    server.server_close()


@pytest.fixture(
    name="search",
    params=[
        es.stac_search_endpoint_handler,
        es.wfs3_collectionid_items_endpoint_handler,
        es.wfs3_collectionid_featureid_endpoint_handler,
    ],
)
def fixture_search(request):
    """Call one of the lambdas that search, return its response"""
    event = {
        "httpMethod": "GET",
        "queryStringParameters": None,
        "pathParameters": {"collectionId": "CBERS4-MUX", "featureId": "A"},
    }
    return lambda: request.param(event, None)


def test_stall(opensearch, search):
    """There is no second attempt, even if it would be answered"""
    opensearch.stalls = 1
    response = search()
    assert response["statusCode"] == "503", response["body"]
    assert opensearch.requests == 1


def test_one_failure(opensearch, search):
    """The second attempt is answered, the caller does not notice the failure"""
    opensearch.failures = 1
    response = search()
    assert response["statusCode"] == "200", response["body"]
    assert json.loads(response["body"])["features"] == [{"id": "A"}]
    assert opensearch.requests == 2


def test_two_failures(opensearch, search):
    """There is no third attempt, even if it would be answered"""
    opensearch.failures = 2
    response = search()
    assert response["statusCode"] == "503", response["body"]
    assert opensearch.requests == 2


def test_no_stall(opensearch, search):
    """A search that is answered is not repeated"""
    assert search()["statusCode"] == "200"
    assert opensearch.requests == 1


def test_search_limits():
    """A search must run out of time before API Gateway does"""
    options = es.SEARCH_CLIENT_OPTIONS
    assert not options["retry_on_timeout"]
    assert sum(options["timeout"]) < API_GATEWAY_TIMEOUT


def test_write_is_not_repeated(opensearch):
    """The clients that write to the index don't use the search options"""
    opensearch.stalls = 1
    client = es.es_connect(
        endpoint="127.0.0.1",
        port=opensearch.server_port,
        use_ssl=False,
        verify_certs=False,
        timeout=0.5,
    )
    with pytest.raises(ConnectionTimeout):
        es.bulk_create_document_in_index(
            es_client=client, stac_items=['{"id": "A"}'], update_if_exists=True
        )
    assert opensearch.requests == 1
