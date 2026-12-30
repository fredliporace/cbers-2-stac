"""collection_test"""

import json
from test.stac_validator import STACValidator

import pytest
from jsonschema.exceptions import ValidationError

from cbers2stac.update_catalog_tree.code import base_stac_catalog


def test_collection_json_schema(tmp_path):
    """test_collection_json_schema"""

    jsv = STACValidator(schema_filename="collection.json")

    # Makes sure that a invalid file is flagged
    collection_filename = "test/fixtures/CBERS_4_MUX_bogus_collection.json"
    with pytest.raises(ValidationError) as context:
        jsv.validate_all(collection_filename)
    assert "'stac_version' is a required property" in context.value.message

    # Checks all Amazonia-1 collections
    collections = ["WFI"]
    for collection in collections:
        col_dict = base_stac_catalog(
            bucket="amazonia-stac", satellite="AMAZONIA", mission="1", camera=collection
        )
        assert col_dict["id"] == "AMAZONIA1-" + collection
        collection_filename = f"{str(tmp_path)}/{collection}_collection.json"
        with open(collection_filename, "w", encoding="utf-8") as out_filename:
            json.dump(col_dict, out_filename, indent=2)
        jsv.validate_all(collection_filename)

    # Checks all CBERS-2 and CBERS-2B collections
    for mission, interval in {
        "2": ["2003-10-21T00:00:00Z", "2009-01-07T23:59:59Z"],
        "2B": ["2007-09-19T00:00:00Z", "2010-03-10T23:59:59Z"],
    }.items():
        col_dict = base_stac_catalog("cbers-stac", "CBERS", mission, "CCD")
        assert col_dict["id"] == f"CBERS{mission}-CCD"
        assert col_dict["extent"]["temporal"]["interval"] == [interval]
        assert list(col_dict["item_assets"]) == [
            "thumbnail",
            "metadata",
            "B1",
            "B2",
            "B3",
            "B4",
            "B5",
        ]
        collection_filename = f"{str(tmp_path)}/CBERS{mission}_CCD_collection.json"
        with open(collection_filename, "w", encoding="utf-8") as out_filename:
            json.dump(col_dict, out_filename, indent=2)
        jsv.validate_all(collection_filename)

    # Checks the CBERS-2B HRC collection
    col_dict = base_stac_catalog("cbers-stac", "CBERS", "2B", "HRC")
    assert col_dict["id"] == "CBERS2B-HRC"
    assert col_dict["summaries"]["gsd"] == [2.7]
    assert list(col_dict["item_assets"]) == ["thumbnail", "metadata", "B1"]
    collection_filename = f"{str(tmp_path)}/CBERS2B_HRC_collection.json"
    with open(collection_filename, "w", encoding="utf-8") as out_filename:
        json.dump(col_dict, out_filename, indent=2)
    jsv.validate_all(collection_filename)

    # Checks all CBERS-4 collections
    collections = ["MUX", "AWFI", "PAN5M", "PAN10M"]
    for collection in collections:
        col_dict = base_stac_catalog("cbers-stac", "CBERS", "4", collection)
        assert col_dict["id"] == "CBERS4-" + collection
        collection_filename = f"{str(tmp_path)}/{collection}_collection.json"
        with open(collection_filename, "w", encoding="utf-8") as out_filename:
            json.dump(col_dict, out_filename, indent=2)
        jsv.validate_all(collection_filename)

    # Checks all CBERS-4A collections
    collections = ["MUX", "WFI", "WPM"]
    for collection in collections:
        col_dict = base_stac_catalog("cbers-stac", "CBERS", "4A", collection)
        assert col_dict["id"] == "CBERS4A-" + collection
        collection_filename = f"{str(tmp_path)}/{collection}_collection.json"
        with open(collection_filename, "w", encoding="utf-8") as out_filename:
            json.dump(col_dict, out_filename, indent=2)
        jsv.validate_all(collection_filename)
