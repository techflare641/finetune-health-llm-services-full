import os
import re
from datetime import datetime, timezone, timedelta
from fnmatch import fnmatch
from time import time
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError
from helpers.logs import logger


class SimpleDataLoader:
    def __init__(self, read_path: str, file_type=None):
        if file_type and not read_path.endswith("." + file_type):
            read_path = read_path.rstrip("/") + "/" + "*." + file_type
        self.file_type = file_type
        self.read_path = read_path

    @property
    def is_s3(self):
        return False

    def batches(self, modifiedBefore=None, modifiedAfter=None) -> (int, str):
        yield 0, self.read_path


class S3DataLoader(SimpleDataLoader):
    def __init__(
        self,
        read_path: str,
        load_batch_size: int = 1000,
        file_type=None,
        credentials=None,
    ):
        super().__init__(read_path, file_type=file_type)
        self.bucket_name, self.prefix, self.pattern = self.parse_read_path(
            self.read_path
        )
        region_name = self.get_region_name(self.bucket_name, credentials)
        if credentials:
            session = boto3.Session(**credentials)
            self.s3 = session.client("s3", region_name=region_name)
        else:
            self.s3 = boto3.client("s3", region_name=region_name)
        logger.debug(
            f"Injest S3 bucket={self.bucket_name}, prefix={self.prefix}, pattern={self.pattern}"
        )
        self.load_batch_size = load_batch_size

    @classmethod
    def parse_read_path(cls, read_path):
        o = urlparse(read_path, allow_fragments=False)
        bucket_name = o.netloc
        pattern = o.path.lstrip("/")
        if pattern.endswith("/"):
            pattern += "*"
        prefix = re.split(r"[\[\?\*]", o.path.lstrip("/"))[0]
        return bucket_name, prefix, pattern

    @classmethod
    def get_region_name(cls, bucket, credentials=None):
        try:
            if credentials:
                session = boto3.Session(**credentials)
                s3_loc = session.client("s3")
            else:
                s3_loc = boto3.client("s3")
            res = s3_loc.get_bucket_location(
                Bucket=bucket,
            )
            return res["LocationConstraint"]
        except Exception:
            logger.debug("Unable to find s3 bucket location.")
            return None

    @property
    def is_s3(self):
        return True

    def batches(self, modifiedBefore=None, modifiedAfter=None, timeout=None):
        # set defaults
        modifiedBefore=modifiedBefore if modifiedBefore else datetime.now(timezone.utc) + timedelta(days=365*100)
        modifiedAfter=modifiedAfter if modifiedAfter else datetime(1900, 1, 1, tzinfo=timezone.utc)

        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket_name,
            Prefix=self.prefix,
            PaginationConfig={"PageSize": min(1000, self.load_batch_size)},
        )
        i = 0
        start_time = time()
        batch = []
        current_batch_dir = None
        for page in pages:
            if "Contents" in page:
                if modifiedBefore and modifiedAfter:
                    # skip old objects
                    objects = filter(
                        lambda o: o["LastModified"] < modifiedBefore and o["LastModified"] > modifiedAfter, page["Contents"]
                    )
                else:
                    objects = page["Contents"]
                # skip directories
                objects = filter(lambda o: not o["Key"].endswith("/"), objects)
                # check wildcard
                objects = filter(
                    lambda o: fnmatch(o["Key"], self.pattern),
                    objects,
                )
                for object in objects:
                    key = f"s3a://{self.bucket_name}/{object['Key']}"
                    dir_prefix = os.path.dirname(key)

                    # If directory changes and batch is non-empty, yield it
                    if current_batch_dir and dir_prefix != current_batch_dir and batch:
                        logger.debug(f"{len(batch)} objects found to ingest in {current_batch_dir}")
                        yield i, batch
                        i += 1
                        batch = []
                    
                    batch.append(key)
                    current_batch_dir = dir_prefix

                    if len(batch) >= self.load_batch_size:
                        logger.debug(f"{self.load_batch_size} objects found to ingest in {current_batch_dir}")
                        yield i, batch
                        i += 1
                        batch = []
            if timeout and time() > start_time + timeout:
                logger.debug("Scanning s3 timedout.")
                break

        if len(batch) > 0:
            logger.debug(f"{len(batch)} objects found to ingest in {current_batch_dir}")
            yield i, batch

    def get_file(self, path=None):
        if path:
            _, _, key = self.parse_read_path(path)
        else:
            key = self.pattern
        file = self.s3.get_object(Bucket=self.bucket_name, Key=key)
        return file["Body"]

    def check_file_exists(self, path=None):
        if path:
            _, _, key = self.parse_read_path(path)
        try:
            self.s3.head_object(Bucket=self.bucket_name, Key=key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                return False
            else:
                raise
