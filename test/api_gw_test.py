"""api_gw_test"""

# Remove warnings when using pytest fixtures
# pylint: disable=redefined-outer-name

import json
from test.conftest import ENDPOINT_URL

# warning disabled, this is used as a pylint fixture
from test.elasticsearch_test import (  # pylint: disable=unused-import
    es_client,
    populate_es_test_case_1,
)
from typing import List, Tuple
from urllib.parse import urlencode

import boto3
import pytest
import requests

from cbers2stac.elasticsearch.es import (
    bulk_create_document_in_index,
    stac_search_endpoint_handler,
)

# Path-style endpoint for the test domain (OPENSEARCH_ENDPOINT_STRATEGY=path)
TEST_OS_ENDPOINT = (
    "http://localhost.localstack.cloud:4566/opensearch/us-east-1/my-domain"
)


# Ids of the items inserted by populate_es_test_case_1
AWFI_ID = "CBERS_4_AWFI_20170409_167_123_L4"  # 2017-04-09T14:09:23Z
MUX_ID = "CBERS_4_MUX_20170528_090_084_L2"  # 2017-05-28T09:01:17Z

# datetime parameter and the ids of the items expected from the search
DATETIME_SEARCHES: List[Tuple[str, List[str]]] = [
    # Open intervals
    ("2017-05-01T00:00:00Z/..", [MUX_ID]),
    ("../2017-05-01T00:00:00Z", [AWFI_ID]),
    ("2017-04-01T00:00:00Z/..", [AWFI_ID, MUX_ID]),
    # The limits belong to the interval
    ("2017-05-28T09:01:17Z/..", [MUX_ID]),
    ("../2017-04-09T14:09:23Z", [AWFI_ID]),
    # Closed intervals
    ("2017-04-01T00:00:00Z/2017-05-01T00:00:00Z", [AWFI_ID]),
    ("2017-04-01T00:00:00Z/2017-06-01T00:00:00Z", [AWFI_ID, MUX_ID]),
    # A date-time selects only the items at that instant
    ("2017-04-09T14:09:23Z", [AWFI_ID]),
    ("2017-04-09T14:09:22Z", []),
]


def to_localstack_url(api_id: str, url: str):
    """
    Converts a API GW url to localstack
    """
    return url.replace("4566", f"4566/restapis/{api_id}").replace(
        "dev", "dev/_user_request_"
    )


def api_gw_lambda_integrate_deploy(
    api_client,
    api: dict,
    api_resource: dict,
    lambda_func: dict,
    http_method: str = "GET",
) -> str:
    """
    Integrate lambda with api gw method and deploy api.
    Return the invokation URL
    """
    lambda_integration_arn = (
        "arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
        f"{lambda_func['FunctionArn']}/invocations"
    )
    api_client.put_integration(
        restApiId=api["id"],
        resourceId=api_resource["id"],
        httpMethod=http_method,
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=lambda_integration_arn,
    )
    api_client.create_deployment(
        restApiId=api["id"],
        stageName="dev",
    )
    return (
        f"{ENDPOINT_URL}/restapis/{api['id']}/dev/_user_request_{api_resource['path']}"
    )


@pytest.fixture
def api_gw_method(request):
    """api gw for testing"""

    marker = request.node.get_closest_marker("api_gw_method_args")
    put_method_args = marker.args[0]["put_method_args"]
    put_method_response_args = marker.args[0]["put_method_response_args"]

    api = None

    def fin():
        """fixture finalizer"""
        if api:
            api_client.delete_rest_api(restApiId=api["id"])

    # Hook teardown (finalizer) code
    request.addfinalizer(fin)

    api_client = boto3.client("apigateway", endpoint_url=ENDPOINT_URL)
    api = api_client.create_rest_api(name="testapi")
    root_resource_id = api_client.get_resources(restApiId=api["id"])["items"][0]["id"]
    api_resource = api_client.create_resource(
        restApiId=api["id"], parentId=root_resource_id, pathPart="test"
    )
    api_client.put_method(
        restApiId=api["id"],
        resourceId=api_resource["id"],
        authorizationType="NONE",
        **put_method_args,
    )
    api_client.put_method_response(
        restApiId=api["id"],
        resourceId=api_resource["id"],
        statusCode="200",
        **put_method_response_args,
    )
    return api_client, api, api_resource


@pytest.mark.api_gw_method_args(
    {
        "put_method_args": {
            "httpMethod": "GET",
        },
        "put_method_response_args": {
            "httpMethod": "GET",
        },
    }
)
@pytest.mark.lambda_function_args(
    {
        "name": "stac_endpoint",
        "handler": "code.handler",
        "environment": {
            "STAC_BUCKET": "bucket",
        },
        "timeout": 30,
        "layers": (
            {
                "output_dir": "./test",
                "layer_dir": "./cbers2stac/layers/common",
                "tag": "common",
            },
        ),
    }
)
def test_root(api_gw_method, lambda_function):
    """
    test_root_endpoint
    """

    # Based on
    # https://stackoverflow.com/questions/58859917/creating-aws-lambda-integrated-api-gateway-resource-with-boto3

    api_client, api, api_resource = api_gw_method
    _, lambda_func = lambda_function

    url = api_gw_lambda_integrate_deploy(api_client, api, api_resource, lambda_func)
    req = requests.get(url, timeout=30)
    assert req.status_code == 200


@pytest.mark.api_gw_method_args(
    {
        "put_method_args": {
            "httpMethod": "GET",
        },
        "put_method_response_args": {
            "httpMethod": "GET",
        },
    }
)
@pytest.mark.lambda_function_args(
    {
        "name": "elasticsearch",
        "handler": "es.stac_search_endpoint_handler",
        "environment": {},
        "timeout": 30,
        "layers": (
            {
                "output_dir": "./test",
                "layer_dir": "./cbers2stac/layers/common",
                "tag": "common",
            },
        ),
    }
)
def test_item_search_get(
    api_gw_method, lambda_function, es_client
):  # pylint: disable=too-many-locals,too-many-statements
    """
    test_item_search_get
    """

    # {'hostname': 'my-domain.us-east-1.es.localhost.localstack.cloud', 'port': '4566'}

    api_client, api, api_resource = api_gw_method
    lambda_client, lambda_func = lambda_function  # pylint: disable=unused-variable
    # ES_ENDPOINT is set by lambda_function
    lambda_client.update_function_configuration(
        FunctionName=lambda_func["FunctionName"],
        Environment={
            "Variables": {
                "ES_ENDPOINT": TEST_OS_ENDPOINT,
                # ES_PORT not required if we are using complete URL as ES_ENDPOINT
                # "ES_PORT": "4566",
                "ES_SSL": "NO",
            }
        },
    )

    populate_es_test_case_1(es_client)
    # Make the new documents searchable before the lambda queries them
    es_client.indices.refresh(index="stac")

    # Empty GET, return all 2 items
    original_url = api_gw_lambda_integrate_deploy(
        api_client, api, api_resource, lambda_func
    )
    req = requests.get(original_url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert len(fcol["features"]) == 2

    # Single collection, return single item
    url = f"{original_url}?collections=CBERS4-MUX"
    req = requests.get(url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert len(fcol["features"]) == 1
    assert fcol["features"][0]["collection"] == "CBERS4-MUX"

    # Two collections, return all items
    url = f"{original_url}?collections=CBERS4-MUX,CBERS4-AWFI"
    req = requests.get(url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert len(fcol["features"]) == 2

    # Paging, no next case
    url = f"{original_url}"
    req = requests.get(url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert "links" not in fcol.keys()

    # Paging, next page
    url = f"{original_url}?limit=1"
    req = requests.get(url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert "links" in fcol.keys()
    assert len(fcol["links"]) == 1
    next_href = to_localstack_url(api["id"], fcol["links"][0]["href"])
    req = requests.get(next_href, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert "links" not in fcol.keys()
    assert fcol["features"][0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # ids
    url = f"{original_url}?ids=CBERS_4_MUX_20170528_090_084_L2"
    req = requests.get(url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert len(fcol["features"]) == 1
    assert fcol["features"][0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # query extension
    url = f"{original_url}?"
    url += urlencode({"query": '{"cbers:data_type": {"eq":"L4"}}'})
    req = requests.get(url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert len(fcol["features"]) == 1
    assert fcol["features"][0]["id"] == "CBERS_4_AWFI_20170409_167_123_L4"

    # datetime
    for dtime, ids in DATETIME_SEARCHES:
        url = f"{original_url}?{urlencode({'datetime': dtime})}"
        req = requests.get(url, timeout=30)
        assert req.status_code == 200, req.text
        fcol = json.loads(req.text)
        assert [item["id"] for item in fcol["features"]] == ids, dtime


@pytest.mark.api_gw_method_args(
    {
        "put_method_args": {
            "httpMethod": "POST",
        },
        "put_method_response_args": {
            "httpMethod": "POST",
        },
    }
)
@pytest.mark.lambda_function_args(
    {
        "name": "elasticsearch",
        "handler": "es.stac_search_endpoint_handler",
        "environment": {},
        "timeout": 30,
        "layers": (
            {
                "output_dir": "./test",
                "layer_dir": "./cbers2stac/layers/common",
                "tag": "common",
            },
        ),
    }
)
def test_item_search_post(
    api_gw_method, lambda_function, es_client
):  # pylint: disable=too-many-locals,too-many-statements
    """
    test_item_search_post
    """

    api_client, api, api_resource = api_gw_method
    lambda_client, lambda_func = lambda_function  # pylint: disable=unused-variable
    # ES_ENDPOINT is set by lambda_function
    lambda_client.update_function_configuration(
        FunctionName=lambda_func["FunctionName"],
        Environment={
            "Variables": {
                "ES_ENDPOINT": TEST_OS_ENDPOINT,
                "ES_SSL": "NO",
            }
        },
    )

    populate_es_test_case_1(es_client)
    # Make the new documents searchable before the lambda queries them
    es_client.indices.refresh(index="stac")

    url = api_gw_lambda_integrate_deploy(
        api_client, api, api_resource, lambda_func, http_method="POST"
    )
    # POST with invalid bbox order, check error status code and message
    req = requests.post(
        url,
        data=json.dumps(
            {
                "collections": ["mycollection"],
                "bbox": [160.6, -55.95, -170, -25.89],
                "limit": 100,
                "datetime": "2019-01-01T00:00:00Z/2019-01-01T23:59:59Z",
            }
        ),
        timeout=30,
    )
    assert req.status_code == 400, req.text
    assert "First lon corner is not western" in req.text

    # Same as above with fixed bbox
    req = requests.post(
        url,
        data=json.dumps(
            {
                "collections": ["mycollection"],
                "bbox": [-170, -25.89, 160.6, -55.95],
                "limit": 100,
                "datetime": "2019-01-01T00:00:00Z/2019-01-01T23:59:59Z",
            }
        ),
        timeout=30,
    )
    assert req.status_code == 200, req.text

    # Paging, no next case
    req = requests.post(url, timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert "links" not in fcol.keys()

    # Paging, next page
    body = {"limit": 1}
    req = requests.post(url, data=json.dumps(body), timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert "links" in fcol.keys()
    assert len(fcol["links"]) == 1
    next_href = to_localstack_url(api["id"], fcol["links"][0]["href"])
    req = requests.post(
        next_href, data=json.dumps({**body, **fcol["links"][0]["body"]}), timeout=30
    )
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert "links" not in fcol.keys()
    assert fcol["features"][0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # ids
    body = {"ids": ["CBERS_4_MUX_20170528_090_084_L2"]}
    req = requests.post(url, data=json.dumps(body), timeout=30)
    assert req.status_code == 200, req.text
    fcol = json.loads(req.text)
    assert len(fcol["features"]) == 1
    assert fcol["features"][0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # datetime
    for dtime, ids in DATETIME_SEARCHES:
        req = requests.post(url, data=json.dumps({"datetime": dtime}), timeout=30)
        assert req.status_code == 200, req.text
        fcol = json.loads(req.text)
        assert [item["id"] for item in fcol["features"]] == ids, dtime

    # intersects, as a geometry and as a feature
    geometry = {
        "type": "Polygon",
        "coordinates": [[[23, 13], [25, 13], [25, 15], [23, 15], [23, 13]]],
    }
    feature = {"type": "Feature", "properties": {}, "geometry": geometry}
    for intersects in (geometry, feature):
        body = {"intersects": intersects}
        req = requests.post(url, data=json.dumps(body), timeout=30)
        assert req.status_code == 200, req.text
        fcol = json.loads(req.text)
        assert len(fcol["features"]) == 1
        assert fcol["features"][0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # Invalid dates, check error status code and the reason from OpenSearch
    for dtime in ("2026-13-45", "2026-13-45/..", "../tomorrow", "2026-11-01/P1M"):
        req = requests.post(url, data=json.dumps({"datetime": dtime}), timeout=30)
        assert req.status_code == 400, req.text
        assert "RequestError(400" in json.loads(req.text)["error"], dtime

    # intersects with an invalid geometry, check error status code
    body = {"intersects": {"type": "Polygon"}}
    req = requests.post(url, data=json.dumps(body), timeout=30)
    assert req.status_code == 400, req.text


@pytest.mark.s3_bucket_args("cbers-stac")
def test_item_search_from_s3(monkeypatch, s3_bucket, es_client):
    """
    test_item_search_from_s3

    The index holds stripped items, as in production, and the complete items
    are read from the bucket
    """

    monkeypatch.setenv("STAC_BUCKET", "cbers-stac")
    monkeypatch.setenv("ES_ENDPOINT", TEST_OS_ENDPOINT)
    monkeypatch.setenv("ES_SSL", "NO")

    with open(
        "test/fixtures/ref_CBERS_4_MUX_20170528_090_084_L2.json", "r", encoding="utf-8"
    ) as fin:
        reference = fin.read()
    items = []
    for row in range(1, 26):
        # Changes the id, the links and the assets of the reference item
        item = reference.replace("090_084", f"090_{row:03d}")
        items.append(json.loads(item))
        s3_bucket[0].put_object(
            Bucket="cbers-stac",
            Key=items[-1]["links"][0]["href"].split("/", 3)[3],
            Body=item,
        )
    # Indexed in reverse order, the search sorts the items by id
    bulk_create_document_in_index(
        es_client=es_client,
        stac_items=[json.dumps(item) for item in reversed(items)],
        stripped=True,
    )
    es_client.indices.refresh(index="stac")

    # One page with 20 items and another with the last 5
    for page, expected in ((1, items[:20]), (2, items[20:])):
        ret = stac_search_endpoint_handler(
            {
                "httpMethod": "POST",
                "body": json.dumps({"limit": 20, "page": page}),
                "headers": {"Host": "localhost"},
                "path": "/search",
                "requestContext": {"path": "/search"},
            },
            None,
        )
        assert ret["statusCode"] == "200", ret["body"]
        fcol = json.loads(ret["body"])
        assert fcol["features"] == expected
        assert ("links" in fcol) == (page == 1)

    # An item that was removed from the bucket, but not yet from the index, is
    # not returned and does not fail the search
    s3_bucket[0].delete_object(
        Bucket="cbers-stac", Key=items[3]["links"][0]["href"].split("/", 3)[3]
    )
    ret = stac_search_endpoint_handler(
        {
            "httpMethod": "POST",
            "body": json.dumps({"limit": 20}),
            "headers": {"Host": "localhost"},
            "path": "/search",
            "requestContext": {"path": "/search"},
        },
        None,
    )
    assert ret["statusCode"] == "200", ret["body"]
    assert json.loads(ret["body"])["features"] == items[:3] + items[4:20]
