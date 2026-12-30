"""Tests of the STAC items for the CBERS-2B HRC scenes"""

import json
from test.stac_validator import STACValidator

import pytest

from cbers2stac.layers.common.cbers_2_stac import (
    build_stac_item_keys,
    candidate_xml_files,
    convert_inpe_to_stac,
    get_keys_from_cbers_am,
)

BUCKETS = {
    "metadata": "cbers-meta-pds",
    "cog": "cbers-pds",
    "stac": "cbers-stac",
}


def test_candidate_xml_files():
    """The XML has the name of the scene"""

    xml = "CBERS_2B_HRC_20090215_177_E_120_4_L2_BAND1.xml"
    assert candidate_xml_files(xml) == [xml]

    # Only A to E were found in INPE's catalog, but any letter is accepted
    xml = "CBERS_2B_HRC_20090215_177_F_120_4_L2_BAND1.xml"
    assert candidate_xml_files(xml) == [xml]


def test_get_keys_from_cbers2b_hrc():
    """The sub-scene is in the ids and in the scene folder"""

    # Looking sideways
    meta = get_keys_from_cbers_am(
        "test/fixtures/CBERS_2B_HRC_20090215_177_E_120_4_L2_BAND1.xml"
    )
    assert meta["mission"] == "CBERS"
    assert meta["number"] == "2B"
    assert meta["sensor"] == "HRC"
    assert meta["projection_name"] == "UTM"
    assert meta["collection"] == "CBERS2B-HRC"
    assert meta["path"] == "177"
    assert meta["row"] == "120"
    assert meta["no_level_id"] == "CBERS_2B_HRC_20090215_177_E_120_4"
    assert meta["download_url"] == (
        "CBERS2B/HRC/177/120/CBERS_2B_HRC_20090215_177_E_120_4_L2"
    )
    assert meta["sat_sensor"] == "CBERS2B/HRC"
    assert meta["sat_number"] == "CBERS-2B"
    assert meta["meta_file"] == "CBERS_2B_HRC_20090215_177_E_120_4_L2_BAND1.xml"
    assert meta["bands"] == ["1"]
    assert meta["off_nadir"] == meta["roll"] == "-3.24527"

    # The row in the XML has no leading zero
    meta = get_keys_from_cbers_am(
        "test/fixtures/CBERS_2B_HRC_20071127_212_D_056_5_L2_BAND1.xml"
    )
    assert meta["row"] == "56"
    assert meta["no_level_id"] == "CBERS_2B_HRC_20071127_212_D_056_5"
    assert meta["download_url"] == (
        "CBERS2B/HRC/212/056/CBERS_2B_HRC_20071127_212_D_056_5_L2"
    )


def test_build_hrc_stac_item_keys():
    """test_build_hrc_stac_item_keys."""

    scene_id = "CBERS_2B_HRC_20090215_177_E_120_4_L2"
    meta = get_keys_from_cbers_am(f"test/fixtures/{scene_id}_BAND1.xml")
    smeta = build_stac_item_keys(meta, BUCKETS, [f"{scene_id}_BAND1.tif"])
    assert smeta["id"] == scene_id
    assert smeta["collection"] == "CBERS2B-HRC"
    assert smeta["properties"]["datetime"] == "2009-02-15T14:50:08Z"
    assert smeta["properties"]["platform"] == "cbers-2b"
    assert smeta["properties"]["instruments"] == ["HRC"]
    assert smeta["properties"]["gsd"] == 2.7
    assert smeta["properties"]["proj:epsg"] == 32719
    assert smeta["properties"]["view:off_nadir"] == 3.24527
    assert smeta["properties"]["cbers:path"] == 177
    assert smeta["properties"]["cbers:row"] == 120
    assert smeta["links"][0]["href"] == (
        f"https://cbers-stac.s3.amazonaws.com/CBERS2B/HRC/177/120/{scene_id}.json"
    )
    prefix = f"CBERS2B/HRC/177/120/{scene_id}/"
    assert list(smeta["assets"]) == ["thumbnail", "metadata", "B1"]
    assert smeta["assets"]["thumbnail"]["href"] == (
        "https://cbers-meta-pds.s3.amazonaws.com/"
        f"{prefix}CBERS_2B_HRC_20090215_177_E_120_4.png"
    )
    assert smeta["assets"]["metadata"]["href"] == (
        f"s3://cbers-pds/{prefix}{scene_id}_BAND1.xml"
    )
    assert smeta["assets"]["B1"]["href"] == (
        f"s3://cbers-pds/{prefix}{scene_id}_BAND1.tif"
    )
    # Not the blue band of the CCD, which is also the B1 of CBERS-2B
    assert smeta["assets"]["B1"]["eo:bands"] == [{"name": "B1", "common_name": "pan"}]

    # No item without the TIF, a different sub-scene is not enough
    for tif_files in [None, [], ["CBERS_2B_HRC_20090215_177_E_120_3_L2_BAND1.tif"]]:
        with pytest.raises(AssertionError, match="Missing CBERS-2B HRC files"):
            build_stac_item_keys(meta, BUCKETS, tif_files)


@pytest.mark.parametrize(
    "scene_id",
    [
        # North hemisphere
        "CBERS_2B_HRC_20071127_212_D_056_5_L2",
        # South hemisphere, looking sideways
        "CBERS_2B_HRC_20090215_177_E_120_4_L2",
        # Center south of 80S
        "CBERS_2B_HRC_20081228_305_C_196_4_L2",
    ],
)
def test_convert_inpe_to_stac(tmp_path, scene_id):
    """The items are valid and equal to the reference ones"""

    output_filename = tmp_path / f"{scene_id}.json"
    convert_inpe_to_stac(
        inpe_metadata_filename=f"test/fixtures/{scene_id}_BAND1.xml",
        stac_metadata_filename=output_filename,
        buckets=BUCKETS,
        tif_files=[f"{scene_id}_BAND1.tif"],
    )
    STACValidator(schema_filename="item.json").validate_all(output_filename)
    with open(f"test/fixtures/ref_{scene_id}.json", encoding="utf-8") as reference:
        assert json.loads(output_filename.read_text()) == json.load(reference)
