from typing import Iterable

from ingestor.annotators import *
from pyspark.sql import functions as F

from .base import BaseIngestor


class TextIngestor(BaseIngestor):
    @property
    def extractors(self) -> Iterable[Transformer]:
        return (
            SlidingTextSplitter()
            .setInputCol("file_content")
            .setOutputCols(["text", "segment_id", "start_index"]),
            IDTimestampAdder()
            .setInputCols(["text", "file_path", "segment_id", "last_modification"])
            .setOutputCols(["id", "timestamp", "year"])
            .setMetaData(["start_index"])
            .setSelects(
                [
                    "file_path",
                    F.col("start_index").cast("integer"),
                    F.col("start_index").cast("integer").alias("start_doc_index"),
                    "file_content",
                ]
            )
            .setIdPrefix(self.knowledge_base_prefix),
        )

    @property
    def ingestion_fields(self):
        return super().ingestion_fields + ["start_index", "start_doc_index"]
