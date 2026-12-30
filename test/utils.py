"""utils for testing"""

import os
import sys

from retry import retry

# TIF files of CBERS-2/2B CCD scenes, the key is the scene id
CCD_TIF_FILES = {
    # Red from CCD1XS
    "CBERS_2B_CCD_20080630_331_114_L2": [
        "CBERS_2B_CCD2XS_20080630_331_114_L2_BAND1.tif",
        "CBERS_2B_CCD1XS_20080630_331_114_L2_BAND2.tif",
        "CBERS_2B_CCD1XS_20080630_331_114_L2_BAND3.tif",
        "CBERS_2B_CCD1XS_20080630_331_114_L2_BAND4.tif",
        "CBERS_2B_CCD2PAN_20080630_331_114_L2_BAND5.tif",
    ],
    # Red from CCD2XS
    "CBERS_2_CCD_20080730_147_110_L2": [
        "CBERS_2_CCD2XS_20080730_147_110_L2_BAND1.tif",
        "CBERS_2_CCD1XS_20080730_147_110_L2_BAND2.tif",
        "CBERS_2_CCD2XS_20080730_147_110_L2_BAND3.tif",
        "CBERS_2_CCD1XS_20080730_147_110_L2_BAND4.tif",
        "CBERS_2_CCD2PAN_20080730_147_110_L2_BAND5.tif",
    ],
    # Center south of 80S
    "CBERS_2B_CCD_20090109_300_197_L2": [
        "CBERS_2B_CCD2XS_20090109_300_197_L2_BAND1.tif",
        "CBERS_2B_CCD1XS_20090109_300_197_L2_BAND2.tif",
        "CBERS_2B_CCD1XS_20090109_300_197_L2_BAND3.tif",
        "CBERS_2B_CCD1XS_20090109_300_197_L2_BAND4.tif",
        "CBERS_2B_CCD2PAN_20090109_300_197_L2_BAND5.tif",
    ],
    # No blue
    "CBERS_2B_CCD_20100310_167_113_L2": [
        "CBERS_2B_CCD1XS_20100310_167_113_L2_BAND2.tif",
        "CBERS_2B_CCD1XS_20100310_167_113_L2_BAND3.tif",
        "CBERS_2B_CCD1XS_20100310_167_113_L2_BAND4.tif",
        "CBERS_2B_CCD2PAN_20100310_167_113_L2_BAND5.tif",
    ],
    # No blue or pan
    "CBERS_2_CCD_20090107_162_095_L2": [
        "CBERS_2_CCD1XS_20090107_162_095_L2_BAND2.tif",
        "CBERS_2_CCD1XS_20090107_162_095_L2_BAND3.tif",
        "CBERS_2_CCD1XS_20090107_162_095_L2_BAND4.tif",
    ],
}


def is_circleci() -> bool:
    """True if executing under circleci"""
    twd = os.environ.get("TOX_WORK_DIR")
    if twd is not None:
        return twd == "/home/runner/work/cbers04aonaws/cbers04aonaws/.tox"
    return False


@retry(AssertionError, tries=10, delay=10)
def check_bucket_files(s3_client, bucket_name, files_no) -> None:
    """Helper to retry checking the number of files in bucket"""
    objs = s3_client.list_objects(Bucket=bucket_name)
    # Key may does not exist initially when bucket is empty
    assert objs.get("Contents")
    assert len(objs["Contents"]) == files_no


@retry(AssertionError, tries=5, delay=2)
def check_queue_size(queue, messages_no) -> None:
    """Helper to retry checking the queue size"""
    queue.load()
    assert int(queue.attributes["ApproximateNumberOfMessages"]) == messages_no


def lambda_response_ok(response: dict) -> bool:
    """
    Check lambda function response, printing body if
    the call failed
    """
    # import pdb; pdb.set_trace()
    failed = response.get("FunctionError")
    if failed:
        print(response["Payload"].read().decode("utf-8"), file=sys.stderr)
    return failed is None
