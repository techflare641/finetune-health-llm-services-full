from typing import Iterable

from ingestor.annotators import *
from pyspark.sql import functions as F

from .base import BaseIngestor


class PdfIngestor(BaseIngestor):
    def read(self, files):
        return self.spark.read.format("binaryFile").load(files)

    @property
    def extractors(self) -> Iterable[Transformer]:
        return (
            PdfExtractor(
                inputCol="content",
                outputCols=[
                    "text",
                    "page_index",
                    "start_index",
                    "start_doc_index",
                    "ocr_metadata",
                    "segment_id",
                ],
                mode=self.get_config("mode", "auto"),
                spark=self.spark,
            ),
            IDTimestampAdder()
            .setInputCols(["text", "path", "segment_id", "modificationTime"])
            .setOutputCols(["id", "timestamp", "year"])
            .setMetaData(["start_index", "page_index", "ocr_metadata"])
            .setSelects(
                [
                    F.col("path").alias("file_path"),
                    F.col("page_index").cast("integer"),
                    F.col("start_index").cast("integer"),
                    F.col("start_doc_index").cast("integer"),
                    F.array_join("pages", "\n").alias("file_content"),
                ]
            )
            .setIdPrefix(self.knowledge_base_prefix),
        )

    @property
    def ingestion_fields(self):
        return super().ingestion_fields + [
            "start_index",
            "page_index",
            "start_doc_index",
        ]
