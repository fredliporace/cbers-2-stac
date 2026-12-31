"""process_new_scene_test"""

import json
import pathlib
from test.utils import CCD_TIF_FILES, check_queue_size

import pytest

from cbers2stac.consume_reconcile_queue.code import populate_queue_with_quicklooks
from cbers2stac.layers.common.dbtable import DBTable
from cbers2stac.layers.common.utils import get_client
from cbers2stac.process_new_scene_queue.code import (  # process_queue
    build_sns_topic_msg_attributes,
    convert_inpe_to_stac,
    get_s3_keys,
    has_complete_l4,
    parse_quicklook_key,
    process_message,
    process_queue,
    process_trigger,
    sqs_messages,
)
from cbers2stac.update_catalog_tree.code import build_catalog_from_s3


def populate_bucket_test_case_1(bucket: str, s3_client):
    """populate_bucket_test_case_1."""
    fixture_prefix = "test/fixtures/cbers_pds_bucket_structure/"
    paths = pathlib.Path(fixture_prefix).rglob("*")
    jpegs = [str(f.relative_to(fixture_prefix)) for f in paths if "jpg" in str(f)]
    for jpeg in jpegs:
        s3_client.upload_file(
            Filename=fixture_prefix + "/" + jpeg, Bucket=bucket, Key=jpeg
        )


def test_parse_quicklook_key():
    """parse_quicklook_key_test"""

    keys = parse_quicklook_key(
        "CBERS4/AWFI/155/135/"
        "CBERS_4_AWFI_20170515_155_135_L2/"
        "CBERS_4_AWFI_20170515_155_135.jpg"
    )
    assert keys["satellite"] == "CBERS4"
    assert keys["camera"] == "AWFI"
    assert keys["path"] == "155"
    assert keys["row"] == "135"
    assert keys["scene_id"] == "CBERS_4_AWFI_20170515_155_135_L2"
    assert keys["collection"] == "CBERS4AWFI"

    keys = parse_quicklook_key(
        "CBERS4A/WPM/209/139/"
        "CBERS_4A_WPM_20200730_209_139_L4/"
        "CBERS_4A_WPM_20200730_209_139.png"
    )
    assert keys["satellite"] == "CBERS4A"
    assert keys["camera"] == "WPM"
    assert keys["path"] == "209"
    assert keys["row"] == "139"
    assert keys["scene_id"] == "CBERS_4A_WPM_20200730_209_139_L4"
    assert keys["collection"] == "CBERS4AWPM"

    # Amazonia1 case
    keys = parse_quicklook_key(
        "AMAZONIA1/WFI/035/020/"
        "AMAZONIA_1_WFI_20220814_035_020_L4/"
        "AMAZONIA_1_WFI_20220814_035_020.png"
    )
    assert keys["satellite"] == "AMAZONIA1"
    assert keys["camera"] == "WFI"
    assert keys["path"] == "035"
    assert keys["row"] == "020"
    assert keys["scene_id"] == "AMAZONIA_1_WFI_20220814_035_020_L4"
    assert keys["collection"] == "AMAZONIA1WFI"


def test_get_s3_keys():
    """get_s3_keys_test"""

    s3_keys = get_s3_keys(
        "CBERS4/AWFI/155/135/"
        "CBERS_4_AWFI_20170515_155_135_L2/"
        "CBERS_4_AWFI_20170515_155_135.jpg"
    )
    assert (
        s3_keys["stac"] == "CBERS4/AWFI/155/135/CBERS_4_AWFI_20170515_155_135_L2.json"
    )
    assert (
        s3_keys["inpe_metadata"]
        == "CBERS4/AWFI/155/135/CBERS_4_AWFI_20170515_155_135_L2/"
        "CBERS_4_AWFI_20170515_155_135_L2_BAND14.xml"
    )
    assert s3_keys["quicklook_keys"]["camera"] == "AWFI"

    s3_keys = get_s3_keys(
        "CBERS4A/WPM/209/139/"
        "CBERS_4A_WPM_20200730_209_139_L4/"
        "CBERS_4A_WPM_20200730_209_139.png"
    )
    assert (
        s3_keys["stac"] == "CBERS4A/WPM/209/139/CBERS_4A_WPM_20200730_209_139_L4.json"
    )
    assert (
        s3_keys["inpe_metadata"]
        == "CBERS4A/WPM/209/139/CBERS_4A_WPM_20200730_209_139_L4/"
        "CBERS_4A_WPM_20200730_209_139_L4_BAND2.xml"
    )
    assert s3_keys["quicklook_keys"]["camera"] == "WPM"

    s3_keys = get_s3_keys(
        "CBERS4A/MUX/219/125/"
        "CBERS_4A_MUX_20210416_219_125_L4/"
        "CBERS_4A_MUX_20210416_219_125.png"
    )
    assert (
        s3_keys["stac"] == "CBERS4A/MUX/219/125/CBERS_4A_MUX_20210416_219_125_L4.json"
    )
    assert (
        s3_keys["inpe_metadata"]
        == "CBERS4A/MUX/219/125/CBERS_4A_MUX_20210416_219_125_L4/"
        "CBERS_4A_MUX_20210416_219_125_L4_BAND6.xml"
    )
    assert s3_keys["quicklook_keys"]["camera"] == "MUX"

    # CBERS2B case, the channel is only in the names of the files
    s3_keys = get_s3_keys(
        "CBERS2B/CCD/331/114/"
        "CBERS_2B_CCD_20080630_331_114_L2/"
        "CBERS_2B_CCD_20080630_331_114.png"
    )
    assert (
        s3_keys["stac"] == "CBERS2B/CCD/331/114/CBERS_2B_CCD_20080630_331_114_L2.json"
    )
    assert (
        s3_keys["inpe_metadata"]
        == "CBERS2B/CCD/331/114/CBERS_2B_CCD_20080630_331_114_L2/"
        "CBERS_2B_CCD_20080630_331_114_L2_BAND2.xml"
    )
    assert s3_keys["quicklook_keys"]["camera"] == "CCD"

    # CBERS2B HRC case, the sub-scene is not part of the path and row
    s3_keys = get_s3_keys(
        "CBERS2B/HRC/177/120/"
        "CBERS_2B_HRC_20090215_177_E_120_4_L2/"
        "CBERS_2B_HRC_20090215_177_E_120_4.png"
    )
    assert (
        s3_keys["stac"]
        == "CBERS2B/HRC/177/120/CBERS_2B_HRC_20090215_177_E_120_4_L2.json"
    )
    assert (
        s3_keys["inpe_metadata"]
        == "CBERS2B/HRC/177/120/CBERS_2B_HRC_20090215_177_E_120_4_L2/"
        "CBERS_2B_HRC_20090215_177_E_120_4_L2_BAND1.xml"
    )
    assert s3_keys["quicklook_keys"]["camera"] == "HRC"
    assert s3_keys["quicklook_keys"]["path"] == "177"
    assert s3_keys["quicklook_keys"]["row"] == "120"

    # Amazonia1 case
    s3_keys = get_s3_keys(
        "AMAZONIA1/WFI/035/020/"
        "AMAZONIA_1_WFI_20220814_035_020_L4/"
        "AMAZONIA_1_WFI_20220814_035_020.png"
    )
    assert (
        s3_keys["stac"]
        == "AMAZONIA1/WFI/035/020/AMAZONIA_1_WFI_20220814_035_020_L4.json"
    )
    assert (
        s3_keys["inpe_metadata"]
        == "AMAZONIA1/WFI/035/020/AMAZONIA_1_WFI_20220814_035_020_L4/"
        "AMAZONIA_1_WFI_20220814_035_020_L4_BAND2.xml"
    )
    assert s3_keys["quicklook_keys"]["camera"] == "WFI"


def test_sns_topic_msg_attr_test():
    """build_sns_topic_msg_attributes_test"""

    buckets = {"metadata": "cbers-meta-pds", "cog": "cbers-pds", "stac": "cbers-stac"}

    stac_meta = convert_inpe_to_stac(
        inpe_metadata_filename="test/fixtures/CBERS_4_MUX_20170528"
        "_090_084_L2_BAND6.xml",
        stac_metadata_filename=None,
        buckets=buckets,
    )
    msg_attr = build_sns_topic_msg_attributes(stac_meta)
    assert msg_attr["links.self.href"] == {
        "DataType": "String",
        "StringValue": "https://cbers-stac.s3.amazonaws.com/CBERS4/"
        "MUX/090/084/CBERS_4_MUX_20170528_090_084_L2.json",
    }


@pytest.mark.s3_bucket_args("cbers-stac")
@pytest.mark.sqs_queue_args("queue")
def test_sqs_mesages(s3_bucket, sqs_queue):
    """
    test_sqs_mesages
    """

    queue = sqs_queue
    s3_client, _ = s3_bucket

    populate_bucket_test_case_1(bucket="cbers-stac", s3_client=s3_client)
    populate_queue_with_quicklooks(
        prefix="CBERS4/MUX/", bucket="cbers-stac", queue=queue.url, suffix=r"\.jpg"
    )
    gen = sqs_messages(queue.url)
    msg = next(gen)
    assert {"bucket", "key"} <= set(msg)
    assert msg["bucket"] == "cbers-stac"


@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["quicklook-queue", "catup_queue"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_mesage(s3_buckets, sqs_queues, sns_topic, dynamodb_table):
    """
    test_process_mesage
    """

    s3_client, _ = s3_buckets
    quicklook_queue = sqs_queues[0]
    catup_queue = sqs_queues[1]
    _, topic = sns_topic
    db_table = dynamodb_table

    fixture_prefix = "test/fixtures/cbers_amazonia_pds_bucket_structure/"
    paths = pathlib.Path(fixture_prefix).rglob("*")
    files = [
        str(f.relative_to(fixture_prefix))
        for f in paths
        if any(ext in str(f) for ext in ["png", "xml"])
    ]
    for upfile in files:
        s3_client.upload_file(
            Filename=fixture_prefix + "/" + upfile, Bucket="cog", Key=upfile
        )

    # CB4A MUX case
    populate_queue_with_quicklooks(
        bucket="cog", prefix="CBERS4A/MUX/", queue=quicklook_queue.url, suffix=r"\.png"
    )
    gen = sqs_messages(quicklook_queue.url)
    msg = next(gen)
    process_message(
        msg=msg,
        buckets={"cog": "cog", "stac": "stac", "metadata": "cbers-stac"},
        sns_target_arn=topic["TopicArn"],
        catalog_update_queue=catup_queue.url,
        catalog_update_table=DBTable.schema()["TableName"],
    )
    assert len(db_table.scan()["Items"]) == 1
    assert (
        db_table.scan()["Items"][0]["stacitem"]
        == "CBERS4A/MUX/222/116/CBERS_4A_MUX_20220810_222_116_L4.json"
    )

    # AMAZONIA1 WFI cases, LEFT and both optics
    populate_queue_with_quicklooks(
        bucket="cog",
        prefix="AMAZONIA1/WFI/",
        queue=quicklook_queue.url,
        suffix=r"\.png",
    )
    gen = sqs_messages(quicklook_queue.url)
    msg = next(gen)
    process_message(
        msg=msg,
        buckets={"cog": "cog", "stac": "stac", "metadata": "cbers-stac"},
        sns_target_arn=topic["TopicArn"],
        catalog_update_queue=catup_queue.url,
        catalog_update_table=DBTable.schema()["TableName"],
    )
    assert len(db_table.scan()["Items"]) == 2
    assert "AMAZONIA1/WFI/033/018/AMAZONIA_1_WFI_20220810_033_018_L4.json" in [
        item["stacitem"] for item in db_table.scan()["Items"]
    ]


@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["quicklook-queue", "catup_queue"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_queue(s3_buckets, sqs_queues, sns_topic, dynamodb_table):
    """
    test_process_queue
    """

    s3_client, _ = s3_buckets
    quicklook_queue = sqs_queues[0]
    catup_queue = sqs_queues[1]
    _, topic = sns_topic
    db_table = dynamodb_table

    fixture_prefix = "test/fixtures/cbers_amazonia_pds_bucket_structure/"
    paths = pathlib.Path(fixture_prefix).rglob("*")
    files = [
        str(f.relative_to(fixture_prefix))
        for f in paths
        if any(ext in str(f) for ext in ["png", "xml"])
    ]
    for upfile in files:
        s3_client.upload_file(
            Filename=fixture_prefix + "/" + upfile, Bucket="cog", Key=upfile
        )

    # CB4A MUX case
    populate_queue_with_quicklooks(
        bucket="cog", prefix="CBERS4A/MUX/", queue=quicklook_queue.url, suffix=r"\.png"
    )
    process_queue(
        stac_bucket="stac",
        cog_pds_meta_pds={"cog": "metadata"},
        queue=quicklook_queue.url,
        message_batch_size=1,
        sns_reconcile_target_arn=topic["TopicArn"],
        catalog_update_queue=catup_queue.url,
        catalog_update_table=DBTable.schema()["TableName"],
        corrupted_xml_queue=None,
    )
    assert len(db_table.scan()["Items"]) == 1
    assert (
        db_table.scan()["Items"][0]["stacitem"]
        == "CBERS4A/MUX/222/116/CBERS_4A_MUX_20220810_222_116_L4.json"
    )
    item = json.loads(
        s3_client.get_object(
            Bucket="stac",
            Key="CBERS4A/MUX/222/116/CBERS_4A_MUX_20220810_222_116_L4.json",
        )["Body"]
        .read()
        .decode("utf-8")
    )
    assert (
        item["assets"]["thumbnail"]["href"]
        == "https://metadata.s3.amazonaws.com/CBERS4A/MUX/222/116/"
        "CBERS_4A_MUX_20220810_222_116_L4/CBERS_4A_MUX_20220810_222_116.png"
    )


@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["catup_queue", "corrupted_xml"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_trigger(s3_buckets, sqs_queues, sns_topic, dynamodb_table):
    """
    test_process_trigger.
    """

    s3_client, _ = s3_buckets
    catup_queue = sqs_queues[0]
    corrupted_xml_queue = sqs_queues[1]
    _, topic = sns_topic
    db_table = dynamodb_table

    fixture_prefix = "test/fixtures/amazonia_pds_invalid_xml/"
    paths = pathlib.Path(fixture_prefix).rglob("*")
    files = [
        str(f.relative_to(fixture_prefix))
        for f in paths
        if any(ext in f.suffix for ext in ["png", "xml"])
    ]
    for upfile in files:
        s3_client.upload_file(
            Filename=fixture_prefix + "/" + upfile, Bucket="cog", Key=upfile
        )

    process_trigger(
        stac_bucket="stac",
        cog_pds_meta_pds={"cog": "metadata"},
        event={
            "Records": [
                {
                    "body": '{"Message": "{\\"Records\\": '
                    '[{\\"s3\\": {\\"bucket\\": {\\"name\\": \\"cog\\"}, '
                    '\\"object\\": {\\"key\\": \\"AMAZONIA1/'
                    "WFI/035/017/AMAZONIA_1_WFI_20210317_035_017_L4/"
                    'AMAZONIA_1_WFI_20210317_035_017.png\\", \\"reconcile\\": 1}}}]}"}'
                }
            ]
        },
        sns_target_arn=topic["TopicArn"],
        sns_reconcile_target_arn=topic["TopicArn"],
        catalog_update_queue=catup_queue.url,
        catalog_update_table=DBTable.schema()["TableName"],
        corrupted_xml_queue=corrupted_xml_queue.url,
    )
    assert len(db_table.scan()["Items"]) == 0
    check_queue_size(corrupted_xml_queue, 1)
    response = get_client("sqs").receive_message(QueueUrl=corrupted_xml_queue.url)
    assert (
        response["Messages"][0]["Body"]
        == "AMAZONIA1/WFI/035/017/AMAZONIA_1_WFI_20210317_035_017_L4/"
        "AMAZONIA_1_WFI_20210317_035_017.png"
    )


def upload_ccd_scene(s3_client, scene_id: str, skip: tuple = ()) -> str:
    """
    Upload a CBERS-2/2B CCD scene to the cog bucket. The TIFs and the quicklook
    are empty, only their names are used.

    skip: files with these suffixes are not uploaded
    Return the quicklook key
    """
    _, mission, _, date, path, row, _ = scene_id.split("_")
    folder = f"CBERS{mission}/CCD/{path}/{row}/{scene_id}"
    xml = f"CBERS_{mission}_CCD1XS_{date}_{path}_{row}_L2_BAND2.xml"
    quicklook = f"CBERS_{mission}_CCD_{date}_{path}_{row}.png"
    contents = {name: b"" for name in CCD_TIF_FILES[scene_id] + [quicklook]}
    contents[xml] = pathlib.Path(f"test/fixtures/{xml}").read_bytes()
    for name, body in contents.items():
        if not name.endswith(tuple(skip)):
            s3_client.put_object(Bucket="cog", Key=f"{folder}/{name}", Body=body)
    return f"{folder}/{quicklook}"


@pytest.mark.parametrize(
    "scene_id, stac_key",
    [
        (
            "CBERS_2B_CCD_20080630_331_114_L2",
            "CBERS2B/CCD/331/114/CBERS_2B_CCD_20080630_331_114_L2.json",
        ),
        (
            "CBERS_2_CCD_20080730_147_110_L2",
            "CBERS2/CCD/147/110/CBERS_2_CCD_20080730_147_110_L2.json",
        ),
        # Center south of 80S
        (
            "CBERS_2B_CCD_20090109_300_197_L2",
            "CBERS2B/CCD/300/197/CBERS_2B_CCD_20090109_300_197_L2.json",
        ),
    ],
)
@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["catup_queue"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_message_ccd(
    s3_buckets, sqs_queues, sns_topic, dynamodb_table, scene_id, stac_key
):  # pylint: disable=too-many-arguments, too-many-positional-arguments
    """
    CBERS-2/2B CCD scenes, all the files of the item must exist
    """
    s3_client, _ = s3_buckets
    process_message(
        msg={"key": upload_ccd_scene(s3_client, scene_id)},
        buckets={"cog": "cog", "stac": "stac", "metadata": "cog"},
        sns_target_arn=sns_topic[1]["TopicArn"],
        catalog_update_queue=sqs_queues[0].url,
        catalog_update_table=DBTable.schema()["TableName"],
    )
    assert [item["stacitem"] for item in dynamodb_table.scan()["Items"]] == [stac_key]
    item = json.loads(
        s3_client.get_object(Bucket="stac", Key=stac_key)["Body"].read().decode("utf-8")
    )
    assert item["id"] == scene_id
    assert list(item["assets"]) == [
        "thumbnail",
        "metadata",
        "B1",
        "B2",
        "B3",
        "B4",
        "B5",
    ]
    in_item = {
        asset["href"]
        .replace("s3://cog/", "")
        .replace("https://cog.s3.amazonaws.com/", "")
        for asset in item["assets"].values()
    }
    in_bucket = {
        obj["Key"] for obj in s3_client.list_objects_v2(Bucket="cog")["Contents"]
    }
    assert in_item == in_bucket


@pytest.mark.parametrize(
    "skip, error",
    [
        (("_BAND1.tif",), "Missing CBERS-2B CCD bands"),
        (("_BAND1.tif", "_BAND5.tif"), "Missing CBERS-2B CCD bands"),
        (("_BAND2.tif",), "Missing CBERS-2B CCD bands"),
        (("_BAND3.tif",), "Missing CBERS-2B CCD bands"),
        (("_BAND4.tif",), "Missing CBERS-2B CCD bands"),
        (("_BAND5.tif",), "Missing CBERS-2B CCD bands"),
        (("_BAND2.xml",), "Can't find metadata"),
    ],
)
@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["catup_queue"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_message_ccd_incomplete(
    s3_buckets, sqs_queues, sns_topic, dynamodb_table, skip, error
):  # pylint: disable=too-many-arguments, too-many-positional-arguments
    """
    There is no item for a CBERS-2/2B CCD scene with a missing file
    """
    s3_client, _ = s3_buckets
    key = upload_ccd_scene(s3_client, "CBERS_2B_CCD_20080630_331_114_L2", skip)
    with pytest.raises(AssertionError, match=error):
        process_message(
            msg={"key": key},
            buckets={"cog": "cog", "stac": "stac", "metadata": "cog"},
            sns_target_arn=sns_topic[1]["TopicArn"],
            catalog_update_queue=sqs_queues[0].url,
            catalog_update_table=DBTable.schema()["TableName"],
        )
    assert "Contents" not in s3_client.list_objects_v2(Bucket="stac")
    assert not dynamodb_table.scan()["Items"]


def upload_hrc_scene(s3_client, scene_id: str, skip: tuple = ()) -> str:
    """
    Upload a CBERS-2B HRC scene to the cog bucket. The TIF and the quicklook
    are empty, only their names are used.

    skip: files with these suffixes are not uploaded
    Return the quicklook key
    """
    path, _, row = scene_id.split("_")[4:7]
    folder = f"CBERS2B/HRC/{path}/{row}/{scene_id}"
    xml = f"{scene_id}_BAND1.xml"
    quicklook = f"{scene_id.removesuffix('_L2')}.png"
    contents = {
        f"{scene_id}_BAND1.tif": b"",
        quicklook: b"",
        xml: pathlib.Path(f"test/fixtures/{xml}").read_bytes(),
    }
    for name, body in contents.items():
        if not name.endswith(tuple(skip)):
            s3_client.put_object(Bucket="cog", Key=f"{folder}/{name}", Body=body)
    return f"{folder}/{quicklook}"


@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["catup_queue"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_message_hrc(s3_buckets, sqs_queues, sns_topic, dynamodb_table):
    """
    CBERS-2B HRC scene, all the files of the item must exist
    """
    s3_client, _ = s3_buckets
    scene_id = "CBERS_2B_HRC_20090215_177_E_120_4_L2"
    stac_key = f"CBERS2B/HRC/177/120/{scene_id}.json"
    process_message(
        msg={"key": upload_hrc_scene(s3_client, scene_id)},
        buckets={"cog": "cog", "stac": "stac", "metadata": "cog"},
        sns_target_arn=sns_topic[1]["TopicArn"],
        catalog_update_queue=sqs_queues[0].url,
        catalog_update_table=DBTable.schema()["TableName"],
    )
    assert [item["stacitem"] for item in dynamodb_table.scan()["Items"]] == [stac_key]
    item = json.loads(
        s3_client.get_object(Bucket="stac", Key=stac_key)["Body"].read().decode("utf-8")
    )
    assert item["id"] == scene_id
    assert item["links"][0]["href"] == f"https://stac.s3.amazonaws.com/{stac_key}"
    assert list(item["assets"]) == ["thumbnail", "metadata", "B1"]
    in_item = {
        asset["href"]
        .replace("s3://cog/", "")
        .replace("https://cog.s3.amazonaws.com/", "")
        for asset in item["assets"].values()
    }
    in_bucket = {
        obj["Key"] for obj in s3_client.list_objects_v2(Bucket="cog")["Contents"]
    }
    assert in_item == in_bucket


@pytest.mark.parametrize(
    "skip, error",
    [
        (("_BAND1.tif",), "Missing CBERS-2B HRC files"),
        (("_BAND1.xml",), "Can't find metadata"),
    ],
)
@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["catup_queue"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_message_hrc_incomplete(
    s3_buckets, sqs_queues, sns_topic, dynamodb_table, skip, error
):  # pylint: disable=too-many-arguments, too-many-positional-arguments
    """
    There is no item for a CBERS-2B HRC scene with a missing file
    """
    s3_client, _ = s3_buckets
    key = upload_hrc_scene(s3_client, "CBERS_2B_HRC_20090215_177_E_120_4_L2", skip)
    with pytest.raises(AssertionError, match=error):
        process_message(
            msg={"key": key},
            buckets={"cog": "cog", "stac": "stac", "metadata": "cog"},
            sns_target_arn=sns_topic[1]["TopicArn"],
            catalog_update_queue=sqs_queues[0].url,
            catalog_update_table=DBTable.schema()["TableName"],
        )
    assert "Contents" not in s3_client.list_objects_v2(Bucket="stac")
    assert not dynamodb_table.scan()["Items"]


@pytest.mark.parametrize(
    "l2_folder, l4_files, expected",
    [
        (
            "CBERS4/PAN5M/153/122/CBERS_4_PAN5M_20191216_153_122_L2",
            ["122.png", "122_L4_BAND1.tif", "122_L4_BAND1.xml"],
            True,
        ),
        (
            "CBERS4/PAN5M/153/122/CBERS_4_PAN5M_20191216_153_122_L2",
            ["122.jpg", "122_L4_BAND1.tif", "122_L4_BAND1.xml"],
            True,
        ),
        # The metadata may be from another band
        (
            "CBERS4/PAN10M/154/121/CBERS_4_PAN10M_20200612_154_121_L2",
            ["121.png", "121_L4_BAND3.tif", "121_L4_BAND3.xml"],
            True,
        ),
        # No L4
        ("CBERS4/PAN5M/153/122/CBERS_4_PAN5M_20191216_153_122_L2", [], False),
        # L4 still being ingested, or not able to be processed
        (
            "CBERS4/PAN5M/153/122/CBERS_4_PAN5M_20191216_153_122_L2",
            ["122_L4_BAND1.tif", "122_L4_BAND1.xml"],
            False,
        ),
        (
            "CBERS4/PAN5M/153/122/CBERS_4_PAN5M_20191216_153_122_L2",
            ["122.png", "122_L4_BAND1.tif"],
            False,
        ),
        # Half of the image
        (
            "CBERS4/AWFI/156/123/CBERS_4_AWFI_20261128_156_123_L2",
            ["123.png", "123_L4_LEFT_BAND14.tif", "123_L4_LEFT_BAND14.xml"],
            False,
        ),
        (
            "AMAZONIA1/WFI/033/018/AMAZONIA_1_WFI_20220810_033_018_L2",
            ["018.png", "018_L4_RIGHT_BAND2.tif", "018_L4_RIGHT_BAND2.xml"],
            False,
        ),
    ],
)
@pytest.mark.s3_bucket_args("cog")
def test_has_complete_l4(s3_bucket, l2_folder, l4_files, expected):
    """
    test_has_complete_l4, the names of the L4 files start after the path
    """
    l2_id = l2_folder.split("/")[-1]
    no_row_id = l2_id.removesuffix("_L2").rsplit("_", 1)[0]
    l2_quicklook = f"{l2_folder}/{l2_id.removesuffix('_L2')}.png"
    l4_folder = l2_folder.removesuffix("_L2") + "_L4"
    for key in [l2_quicklook] + [f"{l4_folder}/{no_row_id}_{n}" for n in l4_files]:
        s3_bucket[0].put_object(Bucket="cog", Key=key, Body=b"")
    assert has_complete_l4(bucket="cog", quicklook_key=l2_quicklook) == expected


def upload_awfi_scene(s3_client, level: int, optics: str = "") -> str:
    """
    Upload the CBERS-4 AWFI scene 20170409_167_123 to the cog bucket, with only
    the files used to create the item. The metadata of the L2 is the one of the
    L4 with a different level.

    optics: _LEFT or _RIGHT for a scene with half of the image
    Return the quicklook key
    """
    scene = "CBERS_4_AWFI_20170409_167_123"
    folder = f"CBERS4/AWFI/167/123/{scene}_L{level}"
    metadata = pathlib.Path(f"test/fixtures/{scene}_L4_BAND14.xml").read_text(
        encoding="utf-8"
    )
    assert metadata.count("<level>4</level>") == 1
    s3_client.put_object(
        Bucket="cog",
        Key=f"{folder}/{scene}_L{level}{optics}_BAND14.xml",
        Body=metadata.replace("<level>4</level>", f"<level>{level}</level>"),
    )
    s3_client.put_object(Bucket="cog", Key=f"{folder}/{scene}.png", Body=b"")
    return f"{folder}/{scene}.png"


@pytest.mark.parametrize(
    "l4_optics, uploads, processed, served, published",
    [
        # L2 ingested before the L4, which removes it. The last L2 is a reconcile
        ("", ["L2", "L4"], ["L2", "L4", "L2"], ["L4"], 2),
        # Both are already in the bucket, in both orders
        ("", ["L2+L4"], ["L2", "L4"], ["L4"], 1),
        ("", ["L2+L4"], ["L4", "L2"], ["L4"], 1),
        # A single level
        ("", ["L4"], ["L4"], ["L4"], 1),
        ("", ["L2"], ["L2"], ["L2"], 1),
        # The L4 has half of the image, both are served
        ("_LEFT", ["L2+L4"], ["L2", "L4"], ["L2", "L4"], 2),
        ("_LEFT", ["L2+L4"], ["L4", "L2"], ["L2", "L4"], 2),
        ("_RIGHT", ["L2+L4"], ["L4", "L2"], ["L2", "L4"], 2),
    ],
)
@pytest.mark.s3_buckets_args(["cog", "stac"])
@pytest.mark.sqs_queues_args(["catup_queue", "items_queue"])
@pytest.mark.dynamodb_table_args({**(DBTable.schema())})
def test_process_message_l2_and_l4(
    s3_buckets,
    sqs_queues,
    sns_topic,
    dynamodb_table,
    l4_optics,
    uploads,
    processed,
    served,
    published,
):  # pylint: disable=too-many-arguments, too-many-positional-arguments, too-many-locals
    """
    Only the L4 is served if the scene has both levels, unless the L4 has only
    half of the image

    uploads: levels uploaded before each of the first messages is processed
    processed: levels of the messages, in order
    served: levels left in the STAC bucket and in the static catalog
    published: number of items sent to the topic, and of catalog updates
    """
    s3_client, _ = s3_buckets
    catup_queue, items_queue = sqs_queues
    sns_client, topic = sns_topic
    sns_client.subscribe(
        TopicArn=topic["TopicArn"],
        Protocol="sqs",
        Endpoint=items_queue.attributes["QueueArn"],
    )

    scene = "CBERS_4_AWFI_20170409_167_123"
    prefix = "CBERS4/AWFI/167/123"
    keys = {}
    for index, processed_level in enumerate(processed):
        for level in uploads[index].split("+") if index < len(uploads) else []:
            keys[level] = upload_awfi_scene(
                s3_client, int(level[1]), l4_optics if level == "L4" else ""
            )
        process_message(
            msg={"key": keys[processed_level]},
            buckets={"cog": "cog", "stac": "stac", "metadata": "cog"},
            sns_target_arn=topic["TopicArn"],
            catalog_update_queue=catup_queue.url,
            catalog_update_table=DBTable.schema()["TableName"],
        )

    items = [f"{scene}_{level}.json" for level in served]
    assert [
        obj["Key"] for obj in s3_client.list_objects_v2(Bucket="stac")["Contents"]
    ] == [f"{prefix}/{item}" for item in items]
    catalog = build_catalog_from_s3(bucket="stac", prefix=prefix)
    assert [link["href"] for link in catalog["links"] if link["rel"] == "item"] == items
    check_queue_size(items_queue, published)
    check_queue_size(catup_queue, published)
    # The catalog update is always requested for the served items
    assert {f"{prefix}/{item}" for item in items} <= {
        item["stacitem"] for item in dynamodb_table.scan()["Items"]
    }
