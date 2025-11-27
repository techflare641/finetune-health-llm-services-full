from typing import Iterable

from ingestor.annotators import *
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StringType, StructField, StructType

from .base import BaseIngestor


class JsonIngestor(BaseIngestor):
    @property
    def schema(self):
        return StructType(
            [
                StructField(self.text_field, ArrayType(StringType())),
            ]
        )

    @property
    def extractors(self) -> Iterable[Transformer]:
        return (
            JsonParser()
            .setSchema(self.schema)
            .setInputCol("file_content")
            .setOutputCol("json"),
            JsonArrayExtractor()
            .setInputCol(f"json.{self.text_field}")
            .setOutputCols(["text", "segment_id"]),
            IDTimestampAdder()
            .setInputCols(["text", "file_path", "segment_id", "last_modification"])
            .setOutputCols(["id", "timestamp", "year"])
            .setSelects(["file_path"])
            .setIdPrefix(self.knowledge_base_prefix),
        )


class JsonSplitterIngestor(JsonIngestor):
    @property
    def text_field(self):
        return "text"

    @property
    def schema(self):
        return ArrayType(
            StructType(
                [
                    StructField(self.text_field, StringType()),
                    StructField("meta", MapType(StringType(), StringType())),
                ]
            )
        )

    @property
    def extractors(self) -> Iterable[Transformer]:
        return (
            JsonParser()
            .setSchema(self.schema)
            .setInputCol("file_content")
            .setOutputCol("json"),
            JsonArrayExtractor()
            .setInputCol("json")
            .setOutputCols(["json", "segment_id"]),
            HTML2MDConverter(inputCol="json.text", outputCol="markdown"),
            SlidingTextSplitter()
            .setInputCol("markdown")
            .setOutputCols(["text", "text_segment_id", "start_index"]),
            IDTimestampAdder(
                inputCols=["text", "file_path", "segment_id", "last_modification"],
                outputCols=["id", "timestamp", "year"],
                selects=[
                    "file_path",
                    F.col("json.meta").alias("meta"),
                    F.col("markdown").alias("file_content"),
                ],
                idCol=F.concat(
                    F.lit(self.knowledge_base_prefix),
                    F.lit("_"),
                    F.when(
                        F.col("json.meta").getItem("id").isNotNull(),
                        F.col("json.meta").getItem("id"),
                    ).otherwise(
                        F.concat(
                            F.regexp_replace(
                                F.regexp_extract(
                                    "file_path", r"/([^/]+?)(\.[^.]*$|$)", 1
                                ),
                                '[_\.\s/*?<>|:"\\,]+',
                                "-",
                            ),
                            F.lit("_"),
                            F.col("segment_id"),
                        )
                    ),
                    F.lit("_"),
                    F.col("text_segment_id"),
                ),
            ),
        )
