from typing import Iterable

from ingestor.annotators import DocExtractor, Renamer, Transformer
from pyspark.sql import functions as F

from .text import TextIngestor


class DocIngestor(TextIngestor):
    def read(self, files):
        return self.spark.read.format("binaryFile").load(files)

    @property
    def extractors(self) -> Iterable[Transformer]:
        return [
            DocExtractor(inputCol="content", outputCols=["file_content"]),
            Renamer(
                selects=[
                    F.col("path").alias("file_path"),
                    F.col("modificationTime").alias("last_modification"),
                ]
            ),
            *super().extractors,
        ]
