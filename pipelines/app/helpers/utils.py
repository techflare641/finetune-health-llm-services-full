import os
import shutil
from itertools import islice
import boto3
from .logs import logger
from .settings import settings as BaseSettings


def clean_spark_temp_directory():
    if os.path.exists(BaseSettings.spark_temp_directory):
        try:
            shutil.rmtree(BaseSettings.spark_temp_directory)
        except:
            logger.warn(f"Unable to clean up spark temp directory.")
    os.makedirs(BaseSettings.spark_temp_directory, exist_ok=True)


def config_boto3_credentials(settings=None):
    if not settings:
        settings = BaseSettings
    boto3.setup_default_session(
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        aws_session_token=settings.aws_session_token,
    )

def chunked_iterable(iterable, size):
    """Yield chunks of the given batch size."""
    it = iter(iterable)
    while chunk := list(islice(it, size)):
        yield chunk
