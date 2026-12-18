import logging
import os

import boto3
from botocore.exceptions import ClientError


def sending_to_s3(file_name: str , bucket: str , bucket_key: str):
    aws_session = boto3.Session(profile_name=os.getenv("AWS_PROFILE"))
    s3_client = aws_session.client("s3",region_name="ca-central-1")
    logger = logging.getLogger(f"etl.{__name__}")

    try:
        s3_client.upload_file(Filename= file_name , Bucket= bucket , Key= bucket_key)
        logger.info("file uploaded successfully")

    except ClientError as e:
        logger.error(e.response.get("Error",{}).get("Message",{}))
        raise