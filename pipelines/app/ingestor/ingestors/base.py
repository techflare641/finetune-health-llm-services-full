import os
from datetime import datetime, timezone
import re
import time
import urllib.parse
from typing import Iterable

from embedding.embeddings import get_embedding_instance
from helpers.dataloader import S3DataLoader, SimpleDataLoader
from helpers.logs import logger
from helpers.settings import settings as BaseSettings
from ingestor.annotators import *
from ingestor.elastic_utils import (
    NotFoundError,
    create_dataset_index,
    create_dataset_metadata,
    create_dataset_template,
    get_index_last_update,
    list_docs_for_file_path,
    refresh_index,
    scale_index_shards_if_neccesary,
    update_metadata_index,
    alert_for_new_errors
)
from ingestor.spark import get_spark_session
from ingestor.utils import print_df
from pyspark.sql import functions as F


class BaseIngestor:
    def __init__(
        self,
        read_path: str,
        file_type=None,
        save_path=None,
        settings=None,
        is_custom=False,
        index_last_update=None,
    ):
        if settings:
            self.settings = settings
        else:
            self.settings = BaseSettings
        self.read_path = re.sub(r"^s3n?://", "s3a://", read_path)
        self.is_custom = is_custom
        self.store_full_text_only = False
        self.save_path = save_path if save_path else self.default_save_path
        self.dataloader = get_data_loader(
            read_path=read_path,
            load_batch_size=self.settings.load_batch_size,
            file_type=file_type,
        )

        self._embedding = None
        self._skip_embedding_override = None
        self._index_last_update = index_last_update
        self._is_delete_mode = False
        logger.debug(
            f"ingestor instance created. ingestor={self.class_name}, read_path={self.read_path}, save_path={self.save_path}"
        )

    @property
    def spark(self):
        return self.embedding.spark

    @property
    def is_delete_mode(self):
        return self._is_delete_mode

    @is_delete_mode.setter
    def is_delete_mode(self, value:bool):
        self._is_delete_mode = value

    @property
    def default_save_path(self):
        if self.read_path.startswith(f"s3a://{self.settings.jsl_data_bucket}"):
            parsed_url = urllib.parse.urlparse(self.read_path)
            directory_base = parsed_url.path.strip("/").split("/")[:1]
            return "-".join(directory_base)
        else:
            pattern = r'[_\.\s/*?<>|:"\\-]'
            parts = self.read_path.rstrip("/").split("/")
            dirname = (
                parts[-2] if re.match(r".*\/([^\/]+)$", self.read_path) else parts[-1]
            )
            dirname = re.sub(pattern, "-", dirname)
            return dirname.lower()

    @property
    def class_name(self):
        return self.__class__.__name__

    @property
    def ingestion_fields(self):
        fields = [
            "id",
            "timestamp",
            "file_path",
            "year",
            "meta",
        ]
        if not self.skip_embedding:
            fields += [
                "text",
                self.embedding.column_format,
            ]
        return fields

    @property
    def knowledge_base_name(self):
        return self.save_path.title()

    @property
    def knowledge_base_prefix(self):
        return re.sub(r'[_\.\s/*?<>|:"\\-]', "_", self.knowledge_base_name).lower()

    @property
    def text_field(self):
        return "text"

    @property
    def function_name(self):
        return self.knowledge_base_name

    @property
    def embedding(self):
        if not self._embedding:
            self._embedding = get_embedding_instance(
                get_spark_session(settings=self.settings), self.settings.embedding
            )
        return self._embedding

    @property
    def es_index_name(self):
        return f"{self.settings.dataset_index_prefix}-{self.embedding.index_prefix}-{self.save_path}".replace(
            " ", "-"
        ).lower()

    @property
    def es_write_operation(self):
        return "update" if self.settings.update_metadata_only else self.settings.elastic_write_operation

    @property
    def extractors(self) -> Iterable[Transformer]:
        raise ValueError(f"No extractor defined for {self.class_name}.")

    @property
    def skip_embedding(self):
        if self._skip_embedding_override is not None:
            return self._skip_embedding_override
        return self.settings.update_metadata_only or self.store_full_text_only

    @skip_embedding.setter
    def skip_embedding(self, value):
        self._skip_embedding_override = value
        # reset the previous embedding pipeline when skip_embedding changes
        self.embedding._pipeline = None

    def remove_skip_embedding_override(self):
        self._skip_embedding_override = None
        # reset the previous embedding pipeline when skip_embedding changes
        self.embedding._pipeline = None

    @property
    def is_jsl_article(self):
        return "Jsl" in self.class_name

    @property
    def index_last_update(self):
        if (
            not self._index_last_update
            and not self.settings.force_reingest_indexes
            and not self.settings.ingest_missing_docs
            and not self.skip_embedding
        ):
            self._index_last_update = get_index_last_update(self.es_index_name)
        return self._index_last_update

    @property
    def should_create_dataset_metadata(self):
        return True

    def filter_existing_docs(self, files):
        existings_docs = set(
            map(
                lambda doc: doc["_source"].get("file_path"),
                list_docs_for_file_path(self.es_index_name, files),
            )
        )
        not_ingesteds = set(files) - existings_docs
        return list(not_ingesteds)

    def get_config(self, key, default=None):
        return self.settings.configs.get(key, default)

    def read(self, files):
        df = self.spark.read.format("binaryFile").load(files)
        return df.select(
            F.col("path").alias("file_path"),
            F.decode("content", "UTF-8").alias("file_content"),
            F.col("modificationTime").alias("last_modification"),
        )

    def format(self, df):
        df = df.select(self.ingestion_fields)
        if not self.skip_embedding:
            df = df.filter(
                (F.col("embedding").isNotNull()) & (F.col("embedding") != F.lit([]))
            )
        else:
            df = df.filter(F.col("text").isNotNull())
        return df

    def proccess(self, df):
        extractors = list(self.extractors)
        return self.embedding.transform(
            df, extractors, skip_embedding=self.skip_embedding
        )

    def save(self, df, index_name, is_delete_mode=False):
        t = time.time()
        es_write_operation = "delete" if is_delete_mode else self.es_write_operation
        if es_write_operation == "delete":
            df = df.select("id")

        writer = df.write.format("es").option(
            "es.write.operation", es_write_operation
        ).option("pushdown", "true").option("es.index.auto.create", "true").option(
            "es.mapping.id", "id"
        ).option(
            "es.batch.write.refresh", "false"
        ).option(
            "es.batch.size.bytes", self.settings.elastic_batch_size_bytes
        ).option(
            "es.batch.size.entries", self.settings.elastic_batch_size_entries
        ).option(
            "es.batch.write.retry.count", "5"
        ).option(
            "es.batch.write.retry.wait", "10s"
        ).mode(
            "append"
        )

        if es_write_operation != "delete":
            writer = writer.option("es.mapping.exclude", "id")

        logger.debug(f"Saving dataframe. index_name={index_name} write_operation={es_write_operation}")
        writer.save(index_name)

        df.unpersist()
        nt = time.time()
        logger.debug(
            f"Partition stored in index. index_name={index_name}, store_time={nt-t:.2f}s"
        )

    def save_full_text(self, df, full_text_index_name, delete_mode=False):
        full_text_df = df.select(
            F.regexp_replace(
                F.element_at(F.split("file_path", "/"), -1), r"\.[^.]*$", ""
            ).alias("id"),
            "timestamp",
            "file_path",
            F.col("file_content").alias("text"),
        ).dropDuplicates(["id"])
        if self.settings.test_mode:
            full_text_df.show(n=2)
        self.save(full_text_df, full_text_index_name, delete_mode)

    def start(self) -> bool:
        logger.info(f"Starting ingestion. index_name={self.es_index_name}")
        start_time = time.time()
        current_ingestion_start_timestamp = datetime.fromtimestamp(start_time, timezone.utc)

        create_dataset_template(self.es_index_name, is_jsl_article=self.is_jsl_article)
        create_dataset_index(self.es_index_name)

        full_text_index_name = None
        if self.is_jsl_article and self.function_name == "medical_research":
            full_text_index_name = f"{self.settings.dataset_index_prefix}-{self.save_path}-full-text".replace(" ", "-").lower()
            create_dataset_template(
                full_text_index_name, is_jsl_article=self.is_jsl_article
            )
            create_dataset_index(full_text_index_name)

        # Create SemanticScholar Additional indices
        additional_indices = []
        if "semanticscholar" in self.read_path.lower():
            additional_index_types = ["abstract-missing", "authors", "citations"]
            for index_type in additional_index_types:
                index_name = f"{self.settings.dataset_index_prefix}-semanticscholar-{index_type}".replace(" ", "-").lower()
                create_dataset_template(index_name)
                create_dataset_index(index_name)
                additional_indices.append(index_name)

        if self.should_create_dataset_metadata:
            if not self.is_custom:
                create_dataset_metadata(
                    self.es_index_name,
                    self.knowledge_base_name,
                    self.function_name,
                )
            update_metadata_index(ingestor=self)
        try:
            if self.index_last_update:
                logger.debug(f"Ingest newer than {self.index_last_update}")
            new_doc_ingested = False
            for i, files in self.dataloader.batches(
                modifiedBefore=current_ingestion_start_timestamp,
                modifiedAfter=self.index_last_update
            ):
                if i < self.settings.skip_batches:
                    logger.debug(f"Skip ingestion for batch={i}")
                    continue
                if self.settings.ingest_missing_docs:
                    files = self.filter_existing_docs(files)
                logger.debug(f"Starting ingestion batch. batch={i}")
                if full_text_index_name:
                    self.ingest_batch(files, full_text_index_name=full_text_index_name)
                else:
                    self.ingest_batch(files)
                new_doc_ingested = True
                if self.settings.test_mode:
                    logger.debug(
                        f"Limit files for test. index_name={self.es_index_name}, skip other batches"
                    )
                    break
            refresh_index(self.es_index_name)
            refresh_index(self.settings.es_write_error_index_name)
            refresh_index(self.settings.parsing_error_index_name)
            if full_text_index_name:
                refresh_index(full_text_index_name)
            if additional_indices:
                for index in additional_indices:
                    refresh_index(index)
            alert_for_new_errors(start_time, self.es_index_name)
            if self.should_create_dataset_metadata:
                update_metadata_index(
                    self,
                    index_path=self.es_index_name,
                    completed=True,
                    new_doc_ingested=new_doc_ingested,
                    updated_upto=int(current_ingestion_start_timestamp.timestamp())
                )
        except NotFoundError:
            logger.info(f"Skip ingestion for deleted kb: {self.es_index_name}")
            return True # skipped
        except Exception as e:
            refresh_index(self.es_index_name)
            refresh_index(self.settings.es_write_error_index_name)
            refresh_index(self.settings.parsing_error_index_name)
            if full_text_index_name:
                refresh_index(full_text_index_name)
            if additional_indices:
                for index in additional_indices:
                    refresh_index(index)
            alert_for_new_errors(start_time, self.es_index_name)
            if self.should_create_dataset_metadata:
                update_metadata_index(
                    self, index_path=self.es_index_name, completed=True, error=True
                )
            raise e
        # TODO: [Temporary] enable shards scaling after revising the numbers of shards
        # finally:
        #     scale_index_shards_if_neccesary(index_name=self.es_index_name)
        #     if full_text_index_name:
        #         scale_index_shards_if_neccesary(index_name=full_text_index_name)
        logger.info(f"ingestion completed. time={time.time()-start_time:.2f}")
        return False # not skipped

    def ingest_batch(self, files, index_name=None, full_text_index_name=None):
        if not index_name:
            index_name = self.es_index_name
        t = time.time()

        logger.debug(
            f"Reading batch files. index_name={index_name}, read_path={self.read_path} batch_time={time.time()-t:.2f}s"
        )
        df = self.read(files)
        if self.settings.test_mode:
            print_df(df)

        logger.debug(
            f"Starting proccess. index_name={index_name} delete_mode={self.is_delete_mode} skip_embedding={self.skip_embedding} batch_time={time.time()-t:.2f}s"
        )
        df_processed = self.proccess(df).cache()
        if self.settings.test_mode:
            print_df(df_processed)

        if full_text_index_name:
            self.save_full_text(df_processed, full_text_index_name, self.is_delete_mode)
        if not self.store_full_text_only:
            logger.debug(
                f"Formating dataframe. index_name={index_name} batch_time={time.time()-t:.2f}s"
            )
            df = self.format(df_processed) if not self.is_delete_mode else df_processed
            if self.settings.test_mode:
                print_df(df)
            logger.debug(
                f"Storing dataframe. index_name={index_name}, ingestor={self.class_name}, batch_time={time.time()-t:.2f}s"
            )
            self.save(df, index_name, self.is_delete_mode)

        # clear the caches to free up the memory
        df_processed.unpersist()
        self.spark.catalog.clearCache()
        logger.debug(f"Batch ingestion completed. batch_time={time.time()-t:.2f}")


def get_data_loader(read_path: str, load_batch_size, file_type=None):
    if read_path.startswith("s3a://"):
        return S3DataLoader(
            read_path=read_path, load_batch_size=load_batch_size, file_type=file_type
        )
    return SimpleDataLoader(read_path=read_path, file_type=file_type)
