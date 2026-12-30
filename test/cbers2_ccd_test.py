"""Tests of the STAC items for the CBERS-2/2B CCD scenes"""

import json
from test.stac_validator import STACValidator
from test.utils import CCD_TIF_FILES

import pytest

from cbers2stac.layers.common.cbers_2_stac import (
    build_stac_item_keys,
    candidate_xml_files,
    convert_inpe_to_stac,
    get_ccd_band_files,
    get_keys_from_cbers_am,
)


def test_candidate_xml_files():
    """The filename has the channel"""

    assert candidate_xml_files("CBERS_2_CCD_20080730_147_110_L2_BAND2.xml") == [
        "CBERS_2_CCD1XS_20080730_147_110_L2_BAND2.xml"
    ]
    assert candidate_xml_files("CBERS_2B_CCD_20080630_331_114_L2_BAND2.xml") == [
        "CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.xml"
    ]


def test_get_keys_from_cbers2():
    """test_get_keys_from_cbers2."""

    # CBERS-2B
    meta = get_keys_from_cbers_am(
        "test/fixtures/CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.xml"
    )
    assert meta["mission"] == "CBERS"
    assert meta["number"] == "2B"
    assert meta["sensor"] == "CCD"
    assert meta["projection_name"] == "UTM"
    assert meta["collection"] == "CBERS2B-CCD"
    assert meta["vz"] == "-7220.335499"
    assert meta["no_level_id"] == "CBERS_2B_CCD_20080630_331_114"
    assert meta["download_url"] == (
        "CBERS2B/CCD/331/114/CBERS_2B_CCD_20080630_331_114_L2"
    )
    assert meta["sat_sensor"] == "CBERS2B/CCD"
    assert meta["sat_number"] == "CBERS-2B"
    assert meta["meta_file"] == "CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.xml"
    # Only the bands from the CCD1XS channel
    assert meta["bands"] == ["2", "3", "4"]
    assert meta["off_nadir"] == "1"

    # CBERS-2
    meta = get_keys_from_cbers_am(
        "test/fixtures/CBERS_2_CCD1XS_20080730_147_110_L2_BAND2.xml"
    )
    assert meta["number"] == "2"
    assert meta["collection"] == "CBERS2-CCD"
    assert meta["download_url"] == (
        "CBERS2/CCD/147/110/CBERS_2_CCD_20080730_147_110_L2"
    )
    assert meta["sat_number"] == "CBERS-2"
    assert meta["off_nadir"] == "0"

    # CBERS-2, looking sideways with the mirror
    meta = get_keys_from_cbers_am(
        "test/fixtures/CBERS_2_CCD1XS_20070820_171_089_L2_BAND2.xml"
    )
    assert abs(float(meta["roll"])) < 0.01
    assert meta["off_nadir"] == "-7.76667"


def test_get_ccd_band_files():
    """test_get_ccd_band_files."""

    tif_files = CCD_TIF_FILES["CBERS_2B_CCD_20080630_331_114_L2"]
    band_files = get_ccd_band_files("CBERS-2B", tif_files)
    assert list(band_files) == ["1", "2", "3", "4", "5"]
    assert list(band_files.values()) == tif_files

    # Red available from both channels, other files are ignored
    assert band_files == get_ccd_band_files(
        "CBERS-2B",
        [
            "CBERS_2B_CCD2XS_20080630_331_114_L2_BAND3.tif",
            "CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.tif.aux.xml",
        ]
        + tif_files,
    )

    # All bands are required
    for tif_file in tif_files:
        with pytest.raises(AssertionError, match="Missing CBERS-2B CCD bands"):
            get_ccd_band_files("CBERS-2B", [f for f in tif_files if f != tif_file])
    with pytest.raises(AssertionError, match=r"bands \['1'\]"):
        get_ccd_band_files(
            "CBERS-2B", CCD_TIF_FILES["CBERS_2B_CCD_20100310_167_113_L2"]
        )
    with pytest.raises(AssertionError, match=r"bands \['1', '5'\]"):
        get_ccd_band_files("CBERS-2", CCD_TIF_FILES["CBERS_2_CCD_20090107_162_095_L2"])
    with pytest.raises(AssertionError, match="Missing CBERS-2 CCD bands"):
        get_ccd_band_files("CBERS-2", None)


def test_build_ccd_stac_item_keys():
    """test_build_ccd_stac_item_keys."""

    buckets = {
        "metadata": "brazil-eosats",
        "cog": "brazil-eosats",
        "stac": "br-eo-stac",
    }

    # CBERS-2B, red from CCD1XS
    meta = get_keys_from_cbers_am(
        "test/fixtures/CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.xml"
    )
    tif_files = CCD_TIF_FILES["CBERS_2B_CCD_20080630_331_114_L2"]
    smeta = build_stac_item_keys(meta, buckets, tif_files)
    assert smeta["id"] == "CBERS_2B_CCD_20080630_331_114_L2"
    assert smeta["collection"] == "CBERS2B-CCD"
    assert smeta["properties"]["datetime"] == "2008-06-30T00:45:55Z"
    assert smeta["properties"]["platform"] == "cbers-2b"
    assert smeta["properties"]["instruments"] == ["CCD"]
    assert smeta["properties"]["gsd"] == 20.0
    assert smeta["properties"]["proj:epsg"] == 32755
    assert smeta["properties"]["view:off_nadir"] == 1.0
    assert smeta["properties"]["sat:platform_international_designator"] == "2007-042A"
    prefix = "CBERS2B/CCD/331/114/CBERS_2B_CCD_20080630_331_114_L2/"
    assert smeta["assets"]["thumbnail"]["href"] == (
        "https://brazil-eosats.s3.amazonaws.com/"
        f"{prefix}CBERS_2B_CCD_20080630_331_114.png"
    )
    assert smeta["assets"]["metadata"]["href"] == (
        f"s3://brazil-eosats/{prefix}CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.xml"
    )
    names = ["blue", "green", "red", "nir", "pan"]
    for index, (tif_file, name) in enumerate(zip(tif_files, names), start=1):
        asset = smeta["assets"][f"B{index}"]
        assert asset["href"] == f"s3://brazil-eosats/{prefix}{tif_file}"
        assert asset["eo:bands"] == [{"name": f"B{index}", "common_name": name}]

    # CBERS-2, red from CCD2XS
    meta = get_keys_from_cbers_am(
        "test/fixtures/CBERS_2_CCD1XS_20080730_147_110_L2_BAND2.xml"
    )
    smeta = build_stac_item_keys(
        meta, buckets, CCD_TIF_FILES["CBERS_2_CCD_20080730_147_110_L2"]
    )
    assert smeta["id"] == "CBERS_2_CCD_20080730_147_110_L2"
    assert smeta["properties"]["sat:platform_international_designator"] == "2003-049A"
    assert smeta["assets"]["B3"]["href"] == (
        "s3://brazil-eosats/CBERS2/CCD/147/110/CBERS_2_CCD_20080730_147_110_L2/"
        "CBERS_2_CCD2XS_20080730_147_110_L2_BAND3.tif"
    )

    # No item without the file list
    with pytest.raises(AssertionError, match="Missing CBERS-2 CCD bands"):
        build_stac_item_keys(meta, buckets)


@pytest.mark.parametrize(
    "scene_id, xml",
    [
        (
            "CBERS_2B_CCD_20080630_331_114_L2",
            "CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.xml",
        ),
        (
            "CBERS_2_CCD_20080730_147_110_L2",
            "CBERS_2_CCD1XS_20080730_147_110_L2_BAND2.xml",
        ),
        # Center south of 80S
        (
            "CBERS_2B_CCD_20090109_300_197_L2",
            "CBERS_2B_CCD1XS_20090109_300_197_L2_BAND2.xml",
        ),
    ],
)
def test_convert_inpe_to_stac(tmp_path, scene_id, xml):
    """The items are valid and equal to the reference ones"""

    output_filename = tmp_path / f"{scene_id}.json"
    convert_inpe_to_stac(
        inpe_metadata_filename=f"test/fixtures/{xml}",
        stac_metadata_filename=output_filename,
        buckets={
            "metadata": "cbers-meta-pds",
            "cog": "cbers-pds",
            "stac": "cbers-stac",
        },
        tif_files=CCD_TIF_FILES[scene_id],
    )
    STACValidator(schema_filename="item.json").validate_all(output_filename)
    with open(f"test/fixtures/ref_{scene_id}.json", encoding="utf-8") as reference:
        assert json.loads(output_filename.read_text()) == json.load(reference)
