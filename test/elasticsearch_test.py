"""elasticsearch_test"""

# Remove warnings when using pytest fixtures
# pylint: disable=redefined-outer-name

import json
import threading
import time
from test.conftest import ENDPOINT_URL
from typing import List, Tuple

import boto3
import opensearchpy
import pytest
from botocore.exceptions import ClientError
from opensearchpy import OpenSearch
from opensearchpy.helpers import BulkIndexError

from cbers2stac.elasticsearch import es
from cbers2stac.elasticsearch.es import (
    InvalidRequestError,
    bulk_create_document_in_index,
    create_document_in_index,
    create_stac_index,
    es_connect,
    parse_bbox,
    parse_datetime,
    process_collections_filter,
    process_feature_filter,
    process_ids_filter,
    process_intersects_filter,
    process_query_extension,
    stac_items_from_documents,
    stac_search,
    strip_stac_item,
)


@pytest.fixture
def es_client(request) -> OpenSearch:
    """Elasticsarch client"""

    domain_name = "my-domain"

    # boto3 ES client
    es_client = None
    # ES client
    client = None

    def fin():
        """fixture finalizer"""

        # Delete all indices
        if client:
            opensearchpy.client.IndicesClient(client).delete("*")
        # Delete ES domains
        if es_client:
            es_client.delete_domain(DomainName=domain_name)

    # Hook teardown (finalizer) code
    request.addfinalizer(fin)

    # Create domain to start localstack's ES service
    es_client = boto3.client("opensearch", endpoint_url=ENDPOINT_URL)
    result = es_client.create_domain(
        DomainName=domain_name, EngineVersion="OpenSearch_2.11"
    )

    # We do not need to split the endpoint anymore
    # endpoint = result["DomainStatus"]["Endpoint"]
    # match = re.match(r"(?P<hostname>[\w\.\-]+):(?P<port>\d+)", endpoint)
    # assert match

    client = es_connect(
        endpoint=result["DomainStatus"]["Endpoint"],
        # port=int(match.groupdict()["port"]),
        use_ssl=False,
        verify_certs=False,
    )

    for _ in range(0, 30):
        if client.ping():
            break
        time.sleep(20)
    assert client.ping()

    # Create the stac index
    create_stac_index(client, timeout=60)

    return client


def populate_es_test_case_1(es_client: OpenSearch):
    """
    Populate ES instance with two items, one CB4 MUX and other
    CB4 AWFI
    """
    stac_items = []
    with open(
        "test/fixtures/ref_CBERS_4_MUX_20170528_090_084_L2.json", "r", encoding="utf-8"
    ) as fin:
        stac_items.append(fin.read())
    with open(
        "test/fixtures/ref_CBERS_4_AWFI_20170409_167_123_L4.json", "r", encoding="utf-8"
    ) as fin:
        stac_items.append(fin.read())

    for stac_item in stac_items:
        create_document_in_index(es_client=es_client, stac_item=stac_item)
    assert es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert es_client.exists(index="stac", id="CBERS_4_AWFI_20170409_167_123_L4")


def populate_es_test_case_2(es_client: OpenSearch):
    """
    Extends populate_es_test_case_1 with Amazonia1 example.
    """
    populate_es_test_case_1(es_client)
    stac_items = []
    with open(
        "test/fixtures/ref_AMAZONIA_1_WFI_20220810_033_018_L4.json",
        "r",
        encoding="utf-8",
    ) as fin:
        stac_items.append(fin.read())
    for stac_item in stac_items:
        create_document_in_index(es_client=es_client, stac_item=stac_item)
    assert es_client.exists(index="stac", id="AMAZONIA_1_WFI_20220810_033_018_L4")


def test_stac_items_from_documents(monkeypatch):
    """test_stac_items_from_documents"""

    monkeypatch.setenv("STAC_BUCKET", "bucket")
    two_reads = threading.Barrier(2, timeout=10)

    def read_item(bucket: str, key: str):
        """The first item is only read after the second one"""
        assert bucket == "bucket"
        if key in ("0", "1"):
            two_reads.wait()
        if key == "0":
            time.sleep(0.2)
        if key == "missing":
            raise RuntimeError("missing item")
        if key in ("NoSuchKey", "AccessDenied"):
            raise ClientError({"Error": {"Code": key}}, "GetObject")
        return {"id": key}

    monkeypatch.setattr(es, "stac_item_from_s3_key", read_item)

    assert not stac_items_from_documents([])

    # Items are read in parallel, the order of the documents is kept
    documents = [{"s3_key": str(num)} for num in range(3 * es.S3_READ_THREADS)]
    # A document with no key is already the item
    documents.insert(2, {"id": "complete"})
    items = stac_items_from_documents(documents)
    assert items == [
        {"id": doc["s3_key"]} if "s3_key" in doc else doc for doc in documents
    ]

    # An error in a single item is not hidden
    with pytest.raises(RuntimeError, match="missing item"):
        stac_items_from_documents([{"s3_key": "2"}, {"s3_key": "missing"}])
    with pytest.raises(ClientError, match="AccessDenied"):
        stac_items_from_documents([{"s3_key": "2"}, {"s3_key": "AccessDenied"}])

    # ... unless the item was removed from the bucket
    assert stac_items_from_documents(
        [{"s3_key": "2"}, {"s3_key": "NoSuchKey"}, {"s3_key": "3"}]
    ) == [{"id": "2"}, {"id": "3"}]


def test_parse_datetime():
    """test_parse_datetime"""

    start, end = parse_datetime("2018-02-12T23:20:50Z")
    assert start == "2018-02-12T23:20:50Z"
    assert end == "2018-02-12T23:20:50Z"

    start, end = parse_datetime("2018-02-12T00:00:00Z/2018-03-18T12:31:12Z")
    assert start == "2018-02-12T00:00:00Z"
    assert end == "2018-03-18T12:31:12Z"

    # Open intervals
    for dtime in ("2018-02-12T00:00:00Z/..", "2018-02-12T00:00:00Z/"):
        assert parse_datetime(dtime) == ("2018-02-12T00:00:00Z", None)
    for dtime in ("../2018-03-18T12:31:12Z", "/2018-03-18T12:31:12Z"):
        assert parse_datetime(dtime) == (None, "2018-03-18T12:31:12Z")
    assert parse_datetime("../..") == (None, None)

    with pytest.raises(InvalidRequestError):
        start, end = parse_datetime("2018-02-12T00:00:00Z/2018-03-18T12:31:12Z/ERROR")

    start, end = parse_datetime(None)
    assert start is None
    assert end is None


def test_parse_bbox():
    """test_parse_bbox"""

    bbox = parse_bbox("-170,70,160,-80")
    assert len(bbox) == 2
    assert bbox[0] == [-170, 70]
    assert bbox[1] == [160, -80]

    # Check inversion for ES convention
    bbox = parse_bbox("-180,-90,180,90")
    assert len(bbox) == 2
    assert bbox[0] == [-180, 90]
    assert bbox[1] == [180, -90]

    bbox = parse_bbox("-170,-80,160,70")
    assert len(bbox) == 2
    assert bbox[0] == [-170, 70]
    assert bbox[1] == [160, -80]


def test_strip_stac_item():
    """test_strip_stac_item"""
    with open(
        "test/fixtures/ref_CBERS_4_MUX_20170528_090_084_L2.json", "r", encoding="utf-8"
    ) as fin:
        item = json.loads(fin.read())
    assert "bbox" in item
    strip = strip_stac_item(item)
    assert "stac_version" not in strip
    assert "stac_extensions" not in strip
    assert "type" not in strip
    assert "links" not in strip
    assert "bbox" not in strip
    assert "assets" not in strip
    assert (
        strip["s3_key"] == "CBERS4/MUX/090/084/CBERS_4_MUX_20170528_" "090_084_L2.json"
    )


def test_connection(es_client):
    """test_connection"""

    # Should be up at this point
    assert es_client.ping()


def test_create_index(es_client):
    """test_create_index"""
    if es_client.indices.exists("stac"):
        es_client.indices.delete(index="stac")
    create_stac_index(es_client, timeout=60)
    assert es_client.indices.exists("stac")


def test_create_document_in_index(es_client):
    """test_create_document_in_index"""

    assert not es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    with open(
        "test/fixtures/ref_CBERS_4_MUX_20170528_090_084_L2.json", "r", encoding="utf-8"
    ) as fin:
        stac_item = fin.read()
    create_document_in_index(es_client=es_client, stac_item=stac_item)
    doc = es_client.get(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert doc["_source"]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # Calling create again should raise an exception...
    with pytest.raises(opensearchpy.ConflictError):
        create_document_in_index(es_client=es_client, stac_item=stac_item)

    # .. unless we use upsert
    create_document_in_index(
        es_client=es_client, stac_item=stac_item, update_if_exists=True
    )
    assert es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")

    # Reset index and call create with upsert option
    es_client.indices.delete(index="stac")
    create_stac_index(es_client, timeout=60)

    assert not es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    create_document_in_index(
        es_client=es_client, stac_item=stac_item, update_if_exists=True
    )
    doc = es_client.get(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert doc["_source"]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # Checking AMAZONIA1 case
    with open(
        "test/fixtures/ref_AMAZONIA_1_WFI_20220810_033_018_L4.json",
        "r",
        encoding="utf-8",
    ) as fin:
        stac_item = fin.read()
    create_document_in_index(es_client=es_client, stac_item=stac_item)
    doc = es_client.get(index="stac", id="AMAZONIA_1_WFI_20220810_033_018_L4")
    assert doc["_source"]["id"] == "AMAZONIA_1_WFI_20220810_033_018_L4"


def test_create_stripped_document_in_index(es_client):
    """test_create_stripped_document_in_index"""

    assert not es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    with open(
        "test/fixtures/ref_CBERS_4_MUX_20170528_090_084_L2.json", "r", encoding="utf-8"
    ) as fin:
        stac_item = json.loads(fin.read())
    create_document_in_index(
        es_client=es_client, stac_item=json.dumps(strip_stac_item(stac_item))
    )
    doc = es_client.get(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert doc["_source"]["id"] == "CBERS_4_MUX_20170528_090_084_L2"


def test_bulk_create_document_in_index(es_client):
    """test_bulk_create_document_in_index"""

    assert not es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")

    # Two distinct items, create
    # Does not use populate_es_test_case_1 here since we are
    # testing bulk insert
    stac_items = []
    with open(
        "test/fixtures/ref_CBERS_4_MUX_20170528_090_084_L2.json", "r", encoding="utf-8"
    ) as fin:
        stac_items.append(fin.read())
    with open(
        "test/fixtures/ref_CBERS_4_AWFI_20170409_167_123_L4.json", "r", encoding="utf-8"
    ) as fin:
        stac_items.append(fin.read())

    inserted_items = bulk_create_document_in_index(
        es_client=es_client, stac_items=stac_items
    )
    assert inserted_items == len(stac_items)

    doc = es_client.get(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert doc["_source"]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    doc = es_client.get(index="stac", id="CBERS_4_AWFI_20170409_167_123_L4")
    assert doc["_source"]["id"] == "CBERS_4_AWFI_20170409_167_123_L4"

    # Calling create again should raise an exception...
    with pytest.raises(BulkIndexError):
        bulk_create_document_in_index(es_client=es_client, stac_items=stac_items)

    # ...unless we use update_if_exists option
    bulk_create_document_in_index(
        es_client=es_client, stac_items=stac_items, update_if_exists=True
    )

    doc = es_client.get(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert doc["_source"]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    doc = es_client.get(index="stac", id="CBERS_4_AWFI_20170409_167_123_L4")
    assert doc["_source"]["id"] == "CBERS_4_AWFI_20170409_167_123_L4"


def test_bulk_create_document_in_index_upsert(es_client):
    """test_bulk_create_document_in_index_upsert"""

    stac_items = []
    with open(
        "test/fixtures/ref_CBERS_4_MUX_20170528_090_084_L2.json", "r", encoding="utf-8"
    ) as fin:
        stac_items.append(fin.read())
    with open(
        "test/fixtures/ref_CBERS_4_AWFI_20170409_167_123_L4.json", "r", encoding="utf-8"
    ) as fin:
        stac_items.append(fin.read())

    assert not es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")

    bulk_create_document_in_index(
        es_client=es_client, stac_items=stac_items, update_if_exists=True
    )

    doc = es_client.get(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert doc["_source"]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    doc = es_client.get(index="stac", id="CBERS_4_AWFI_20170409_167_123_L4")
    assert doc["_source"]["id"] == "CBERS_4_AWFI_20170409_167_123_L4"


def test_bulk_create_document_in_index_l2_and_l4(es_client):
    """
    An L4 removes the L2 of the same scene from the index, unless it has only
    half of the image
    """

    def item_pair(l4_id: str) -> Tuple[str, str]:
        """Return the L2 and the L4 of a scene, from the reference L4"""
        with open(f"test/fixtures/ref_{l4_id}.json", "r", encoding="utf-8") as fin:
            l4_item = fin.read()
        return l4_item.replace("_L4", "_L2").replace("_LEFT", ""), l4_item

    def index_items(*stac_items: str) -> int:
        """Same options as in production"""
        return bulk_create_document_in_index(
            es_client=es_client,
            stac_items=list(stac_items),
            update_if_exists=True,
            stripped=True,
        )

    def indexed(scene: str) -> List[str]:
        """Return the levels of the scene that are in the index"""
        return [
            level
            for level in ("L2", "L4")
            if es_client.exists(index="stac", id=f"{scene}_{level}")
        ]

    complete = "CBERS_4_AWFI_20170409_167_123"
    l2_item, l4_item = item_pair(f"{complete}_L4")
    half = "AMAZONIA_1_WFI_20220810_033_018"
    half_l2_item, half_l4_item = item_pair(f"{half}_L4")

    # No L2 in the index, the L4 is indexed twice
    assert index_items(l4_item) == 1
    assert index_items(l4_item) == 1
    assert indexed(complete) == ["L4"]
    es_client.delete(index="stac", id=f"{complete}_L4")

    # L2 indexed before, the other items are not changed
    assert index_items(l2_item, half_l2_item) == 2
    assert indexed(complete) == ["L2"]
    assert index_items(l4_item) == 1
    assert indexed(complete) == ["L4"]
    assert indexed(half) == ["L2"]

    # Same batch, in both orders. Only the inserted items are counted
    assert index_items(l2_item, l4_item) == 2
    assert indexed(complete) == ["L4"]
    assert index_items(l4_item, l2_item) == 2
    assert indexed(complete) == ["L4"]

    # Half of the image, in both orders
    assert index_items(half_l4_item) == 1
    assert indexed(half) == ["L2", "L4"]
    assert index_items(half_l2_item) == 1
    assert indexed(half) == ["L2", "L4"]


def test_basic_search(es_client: OpenSearch):
    """test_basic_search"""

    populate_es_test_case_1(es_client)

    # All items are returned for empty query, sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)
    res = stac_search(es_client=es_client).execute()
    assert res["hits"]["total"]["value"] == 2
    assert len(res) == 2

    # Test limit on the number of results
    res = stac_search(es_client=es_client, limit=1).execute()
    assert res["hits"]["total"]["value"] == 2
    assert len(res) == 1

    # Single item depending on date range
    res = stac_search(
        es_client=es_client, start_date="2017-05-28T00:00:00.000"
    ).execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    res = stac_search(es_client=es_client, end_date="2017-04-10T00:00:00.000").execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0]["id"] == "CBERS_4_AWFI_20170409_167_123_L4"

    # Geo search
    res = stac_search(
        es_client=es_client,
        start_date="2010-04-10T00:00:00.000",
        end_date="2018-04-10T00:00:00.000",
        bbox=[[24.13, 14.34], [24.13, 14.34]],
    )
    res = res.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"
    # print(res[0].to_dict())

    # Geo search for whole envelope, was raising error when
    # update to ES 7.7
    res = stac_search(
        es_client=es_client,
        start_date=None,
        end_date=None,
        bbox=[[-180.0, 90.0], [180.0, -90.0]],
    )
    res = res.execute()
    assert res["hits"]["total"]["value"] == 2

    # Query extension (eq operator only)
    empty_query = stac_search(es_client=es_client)
    res = process_query_extension(dsl_query=empty_query, query_params={}).execute()
    assert res["hits"]["total"]["value"] == 2

    query = process_query_extension(
        dsl_query=empty_query, query_params={"cbers:data_type": {"eq": "L2"}}
    )
    # print(json.dumps(query.to_dict(), indent=2))
    res = query.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:data_type"] == "L2"

    query = process_query_extension(
        dsl_query=empty_query, query_params={"cbers:data_type": {"eq": "L4"}}
    )
    # print(json.dumps(query.to_dict(), indent=2))
    res = query.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:data_type"] == "L4"

    query = process_query_extension(
        dsl_query=empty_query, query_params={"cbers:path": {"eq": 90}}
    )
    # print(json.dumps(query.to_dict(), indent=2))
    res = query.execute()
    # print(res.to_dict())
    # for hit in res:
    #    print(hit.to_dict())
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:path"] == 90


def test_basic_search_am1(es_client: OpenSearch):
    """
    Extends test_basic_search with Amazonia1 data.
    """

    populate_es_test_case_2(es_client)

    # All items are returned for empty query, sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)
    res = stac_search(es_client=es_client).execute()
    assert res["hits"]["total"]["value"] == 3
    assert len(res) == 3

    # Single item depending on date range
    res = stac_search(
        es_client=es_client, start_date="2022-08-10T00:00:00.000"
    ).execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0]["id"] == "AMAZONIA_1_WFI_20220810_033_018_L4"

    res = stac_search(es_client=es_client, end_date="2022-08-11T00:00:00.000").execute()
    assert res["hits"]["total"]["value"] == 3
    assert "AMAZONIA_1_WFI_20220810_033_018_L4" in [scn["id"] for scn in res]

    # Geo search
    res = stac_search(
        es_client=es_client,
        start_date="2010-04-10T00:00:00.000",
        end_date="2022-08-11T00:00:00.000",
        bbox=[[-40, -15], [-40, -15]],
    )
    res = res.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0]["id"] == "AMAZONIA_1_WFI_20220810_033_018_L4"
    # print(res[0].to_dict())

    # Geo search for whole envelope, was raising error when
    # update to ES 7.7
    res = stac_search(
        es_client=es_client,
        start_date=None,
        end_date=None,
        bbox=[[-180.0, 90.0], [180.0, -90.0]],
    )
    res = res.execute()
    assert res["hits"]["total"]["value"] == 3

    # Query extension (eq operator only)
    empty_query = stac_search(es_client=es_client)
    res = process_query_extension(dsl_query=empty_query, query_params={}).execute()
    assert res["hits"]["total"]["value"] == 3

    query = process_query_extension(
        dsl_query=empty_query, query_params={"amazonia:data_type": {"eq": "L2"}}
    )
    # print(json.dumps(query.to_dict(), indent=2))
    res = query.execute()
    assert res["hits"]["total"]["value"] == 0

    query = process_query_extension(
        dsl_query=empty_query, query_params={"amazonia:data_type": {"eq": "L4"}}
    )
    # print(json.dumps(query.to_dict(), indent=2))
    res = query.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["amazonia:data_type"] == "L4"

    query = process_query_extension(
        dsl_query=empty_query, query_params={"amazonia:path": {"eq": 33}}
    )
    # print(json.dumps(query.to_dict(), indent=2))
    res = query.execute()
    # print(res.to_dict())
    # for hit in res:
    #    print(hit.to_dict())
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["amazonia:path"] == 33


def test_query_extension_search(es_client):  # pylint: disable=too-many-statements
    """test_query_extension_search"""

    populate_es_test_case_1(es_client)

    empty_query = stac_search(es_client=es_client)
    q_dsl = process_query_extension(dsl_query=empty_query, query_params={})

    # Start with an empty query
    assert q_dsl.to_dict()["query"] == {"match_all": {}}

    # eq operator
    q_payload = {"instruments": {"eq": '["MUX"]'}, "cbers:data_type": {"eq": "L2"}}
    q_dsl = process_query_extension(dsl_query=empty_query, query_params=q_payload)
    assert q_dsl.to_dict()["query"] == {
        "bool": {
            "must": [
                {"match": {"properties.instruments": '["MUX"]'}},
                {"match": {"properties.cbers:data_type": "L2"}},
            ]
        }
    }
    # All items are returned for empty query, sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:data_type"] == "L2"

    # neq and eq operator
    q_payload = {"instruments": {"eq": '["MUX"]'}, "cbers:data_type": {"neq": "L4"}}
    q_dsl = process_query_extension(dsl_query=empty_query, query_params=q_payload)

    assert q_dsl.to_dict()["query"] == {
        "bool": {
            "must_not": [{"match": {"properties.cbers:data_type": "L4"}}],
            "must": [{"match": {"properties.instruments": '["MUX"]'}}],
        }
    }
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:data_type"] == "L2"

    # gt, gte, lt, lte operators
    q_payload = {"cbers:path": {"gte": 90, "lte": 90}}
    q_dsl = process_query_extension(dsl_query=empty_query, query_params=q_payload)
    # print(q_dsl.to_dict()['query'])
    assert q_dsl.to_dict()["query"] == {
        "bool": {
            "must": [
                {"range": {"properties.cbers:path": {"gte": 90}}},
                {"range": {"properties.cbers:path": {"lte": 90}}},
            ]
        }
    }
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:path"] == 90

    q_payload = {"cbers:path": {"gt": 90, "lt": 90}}
    q_dsl = process_query_extension(dsl_query=empty_query, query_params=q_payload)
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 0

    # startsWith operator
    q_payload = {
        "cbers:data_type": {"startsWith": "L"},
        "instruments": {"eq": '["MUX"]'},
    }
    q_dsl = process_query_extension(dsl_query=empty_query, query_params=q_payload)
    # assert q_dsl.to_dict()['query'] == \
    #                     {'bool':
    #                      {'must':
    #                       [{'query_string':
    #                         {'default_field': 'properties.cbers:data_type',
    #                          'query': 'L*'}},
    #                        {'query_string':
    #                         {'default_field': 'properties.instruments',
    #                          'query': '["MU*'}}]}}
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:data_type"] == "L2"
    assert res[0].to_dict()["properties"]["instruments"] == ["MUX"]

    # endsWith, contains operators
    q_payload = {"cbers:data_type": {"endsWith": "2"}, "instruments": {"contains": "U"}}
    q_dsl = process_query_extension(dsl_query=empty_query, query_params=q_payload)
    # print(q_dsl.to_dict()['query'])
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["cbers:data_type"] == "L2"
    assert res[0].to_dict()["properties"]["instruments"] == ["MUX"]


def test_collection_filter_search(es_client):
    """test_collection_filter_search"""

    populate_es_test_case_1(es_client)

    # Sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)

    assert es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert es_client.exists(index="stac", id="CBERS_4_AWFI_20170409_167_123_L4")

    empty_query = stac_search(es_client=es_client)

    # Only items in MUX collection
    q_dsl = process_collections_filter(
        dsl_query=empty_query, collections=["CBERS4-MUX"]
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["instruments"][0] == "MUX"

    # Only items in AWFI collection
    q_dsl = process_collections_filter(
        dsl_query=empty_query, collections=["CBERS4-AWFI"]
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["instruments"][0] == "AWFI"

    # Unknown collection, should return no items
    q_dsl = process_collections_filter(
        dsl_query=empty_query, collections=["NOCOLLECTIONS"]
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 0

    # Two collections, should return both items
    q_dsl = process_collections_filter(
        dsl_query=empty_query, collections=["CBERS4-MUX", "CBERS4-AWFI"]
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 2

    # Two collections, only one MUX item returned
    q_dsl = process_collections_filter(
        dsl_query=empty_query, collections=["CBERS4-MUX", "NOCOLLECTION"]
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["instruments"][0] == "MUX"


def test_feature_filter_search(es_client):
    """test_feature_filter_search"""

    populate_es_test_case_1(es_client)

    # Sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)

    assert es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert es_client.exists(index="stac", id="CBERS_4_AWFI_20170409_167_123_L4")

    empty_query = stac_search(es_client=es_client)

    # Single MUX item
    q_dsl = process_feature_filter(
        dsl_query=empty_query, feature_ids=["CBERS_4_MUX_20170528_090_084_L2"]
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # Unknown collection, should return no items
    q_dsl = process_feature_filter(dsl_query=empty_query, feature_ids=["NOID"])
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 0


def test_process_intersects_filter(es_client):
    """test_process_intersects_filter, geometry wrapped in a feature"""

    populate_es_test_case_1(es_client)

    empty_query = stac_search(es_client=es_client)
    geometry = {
        "type": "Feature",
        "properties": {},
        "geometry": {
            "type": "Polygon",
            "coordinates": [
                [
                    [-180.0, -90.0],
                    [-180.0, 90.0],
                    [180.0, 90.0],
                    [180.0, -90.0],
                    [-180.0, -90.0],
                ]
            ],
        },
    }
    q_dsl = process_intersects_filter(dsl_query=empty_query, geometry=geometry)
    # All items are returned for empty query, sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 2

    # Change the polygon to intersect with a single scene
    geometry["geometry"]["coordinates"] = [
        [[23, 13], [25, 13], [25, 15], [23, 15], [23, 13]]
    ]
    q_dsl = process_intersects_filter(dsl_query=empty_query, geometry=geometry)
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["instruments"][0] == "MUX"


def test_process_intersects_filter_plain_geometry(es_client):
    """
    test_process_intersects_filter_plain_geometry, all GeoJSON geometry types
    """

    populate_es_test_case_1(es_client)
    es_client.indices.refresh(index="stac")

    mux_id = "CBERS_4_MUX_20170528_090_084_L2"
    awfi_id = "CBERS_4_AWFI_20170409_167_123_L4"

    # Points inside each one of the scenes
    mux_point = [24.1, 14.3]
    awfi_point = [-58.0, -20.5]
    # Crosses the MUX scene only
    line = [[22.0, 14.3], [26.0, 14.3]]
    mux_ring = [[23, 13], [25, 13], [25, 15], [23, 15], [23, 13]]
    awfi_ring = [[-59, -21], [-57, -21], [-57, -20], [-59, -20], [-59, -21]]

    cases = [
        ({"type": "Point", "coordinates": mux_point}, [mux_id]),
        ({"type": "Point", "coordinates": [0.0, 0.0]}, []),
        (
            {"type": "MultiPoint", "coordinates": [mux_point, awfi_point]},
            [awfi_id, mux_id],
        ),
        ({"type": "LineString", "coordinates": line}, [mux_id]),
        ({"type": "MultiLineString", "coordinates": [line]}, [mux_id]),
        ({"type": "Polygon", "coordinates": [mux_ring]}, [mux_id]),
        (
            {"type": "MultiPolygon", "coordinates": [[mux_ring], [awfi_ring]]},
            [awfi_id, mux_id],
        ),
        (
            {
                "type": "GeometryCollection",
                "geometries": [
                    {"type": "Point", "coordinates": mux_point},
                    {"type": "Polygon", "coordinates": [awfi_ring]},
                ],
            },
            [awfi_id, mux_id],
        ),
    ]
    for geometry, expected_ids in cases:
        feature = {"type": "Feature", "properties": {}, "geometry": geometry}
        # The plain geometry and the feature with the same geometry are equivalent
        for intersects in (geometry, feature):
            query = process_intersects_filter(
                dsl_query=stac_search(es_client=es_client), geometry=intersects
            )
            ids = [item.to_dict()["id"] for item in query.execute()]
            assert ids == expected_ids, intersects


def test_ids_filter_search(es_client):
    """test_ids_filter_search"""

    populate_es_test_case_1(es_client)

    # Sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)

    assert es_client.exists(index="stac", id="CBERS_4_MUX_20170528_090_084_L2")
    assert es_client.exists(index="stac", id="CBERS_4_AWFI_20170409_167_123_L4")

    empty_query = stac_search(es_client=es_client)

    # Only MUX item
    q_dsl = process_ids_filter(
        dsl_query=empty_query, ids=["CBERS_4_MUX_20170528_090_084_L2"]
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["instruments"][0] == "MUX"

    # Two ids
    q_dsl = process_ids_filter(
        dsl_query=empty_query,
        ids=["CBERS_4_MUX_20170528_090_084_L2", "CBERS_4_AWFI_20170409_167_123_L4"],
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 2

    # Two ids, only one MUX item returned
    q_dsl = process_ids_filter(
        dsl_query=empty_query,
        ids=["CBERS_4_MUX_20170528_090_084_L2", "CBERS_5_AWFI_20170409_167_123_L4"],
    )
    res = q_dsl.execute()
    assert res["hits"]["total"]["value"] == 1
    assert res[0].to_dict()["properties"]["instruments"][0] == "MUX"


def test_paging(es_client):
    """test_paging"""

    populate_es_test_case_1(es_client)

    # All items are returned for empty query, sleeps for 2 seconds
    # before searching to allow ES to index the documents.
    # See
    # https://stackoverflow.com/questions/45936211/check-if-elasticsearch-has-finished-indexing
    # for a possibly better solution
    time.sleep(2)
    res = stac_search(es_client=es_client, limit=1, page=1).execute()
    assert len(res) == 1
    assert res["hits"]["total"]["value"] == 2
    assert res[0]["id"] == "CBERS_4_AWFI_20170409_167_123_L4"

    res = stac_search(es_client=es_client, limit=1, page=2).execute()
    assert len(res) == 1
    assert res["hits"]["total"]["value"] == 2
    assert res[0]["id"] == "CBERS_4_MUX_20170528_090_084_L2"

    # past last page
    res = stac_search(es_client=es_client, limit=1, page=3).execute()
    assert len(res) == 0
    assert res["hits"]["total"]["value"] == 2
