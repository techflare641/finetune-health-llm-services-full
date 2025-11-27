import traceback
import datetime

from pyspark.ml import Transformer
from pyspark.ml.param.shared import HasInputCol, HasInputCols, HasOutputCol
from pyspark.ml.param import Param, Params
from pyspark.ml.util import DefaultParamsWritable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType
)

from ingestor.extractors.xml import XMLArticleParser, PMIDXMLParser
from helpers.settings import settings

class XMLParser(Transformer, HasInputCols, HasOutputCol, DefaultParamsWritable):
    schema = Param(Params._dummy(), "schema", "JSON schema to parse the JSON strings")

    def __init__(self, inputCols=["file_path", "file_content"], outputCol="json", schema=None):
        super(XMLParser, self).__init__()
        self._set(
            inputCols=inputCols,
            outputCol=outputCol,
            schema=schema
          )

    def setInputCols(self, value):
        return self._set(inputCols=value)

    def setOutputCol(self, value):
        return self._set(outputCol=value)

    def setSchema(self, value):
        return self._set(schema=value)

    def getSchema(self):
        return self.getOrDefault(self.schema)

    def detect_source_and_parse(self, file_path, file_content):
        file_path = file_path.lower()
        filename = file_path.split("/")[-1]

        parser = (
            PMIDXMLParser
            if "pubmed" in file_path and not filename.startswith("pmc")
            else XMLArticleParser
        )

        try:
            article_json = parser.parse(file_content, file_path)
            return {"json": article_json, "error": None}
        except Exception as e:
            # Capture full stack trace
            stack_trace = traceback.format_exc()
            return {
                "json": None,
                "error": {
                    "error_message": str(e),
                    "stack_trace": stack_trace,
                    "timestamp": datetime.datetime.now(datetime.timezone.utc),
                },
            }

    def write_parsing_errors_to_es(self, error_df):
        # format error_df
        error_df = error_df.select(
            "file_path",
            F.col("result.error.error_message").alias("error_message"),
            F.col("result.error.stack_trace").alias("stack_trace"),
            F.col("result.error.timestamp").alias("timestamp"),
        )
        # write to ES
        error_df.write.format("es").option(
            "es.write.operation", "index"
        ).option("pushdown", "true").option("es.index.auto.create", "true").option(
            "es.batch.write.refresh", "false"
        ).option(
            "es.batch.size.bytes", settings.elastic_batch_size_bytes
        ).option(
            "es.batch.size.entries", settings.elastic_batch_size_entries
        ).mode(
            "append"
        ).save(
            settings.parsing_error_index_name
        )
        error_df.unpersist()

    def _transform(self, dataset):
        file_path, file_content = self.getInputCols()
        outputCol = self.getOutputCol()
        json_schema = self.getSchema()
        error_schema = StructType(
            [
                StructField("error_message", StringType()),
                StructField("stack_trace", StringType()),
                StructField("timestamp", TimestampType())
            ]
        )

        xml_article_parser_udf = F.udf(
            self.detect_source_and_parse,
            StructType(
                [StructField("json", json_schema), StructField("error", error_schema)]
            ),
        )
        initial_cols = dataset.columns
        processed_df = dataset.withColumn("result", xml_article_parser_udf(file_path, file_content))
        # Separate parsed_df and error_df
        error_df = processed_df.filter(F.col("result.error").isNotNull())
        parsed_df = processed_df.filter(F.col("result.error").isNull()).select(
            *initial_cols,
            F.col("result.json").alias(outputCol)
        )
        self.write_parsing_errors_to_es(error_df)
        return parsed_df


class JournalRankingAppender(
    Transformer, HasInputCol, HasOutputCol, DefaultParamsWritable
):
    spark = Param(Params._dummy(), "spark", "Current spark session")
    journal_ranking_csv_filepath = f"s3a://{settings.jsl_data_bucket}/JournalRanking/journal_ranking.csv"

    def __init__(self, spark=None):
        super(JournalRankingAppender, self).__init__()
        self._set(spark=spark)

    def setSpark(self, value):
        return self._set(spark=value)

    def getSpark(self):
        return self.getOrDefault(self.spark)

    def _transform(self, dataset):
        spark = self.getSpark()

        journal_ranking_df = (
            spark.read
            .option("header", "true")
            .csv(f"s3a://{settings.jsl_data_bucket}/JournalRanking/journal_ranking.csv")
            .withColumn("issn", F.split("issn", ","))
            .withColumnRenamed("year", "jr_year")
        )

        max_jr_year = journal_ranking_df.agg(F.max("jr_year")).collect()[0][0]
        dataset = dataset.join(
            F.broadcast(journal_ranking_df),
            (
                F.array_contains(
                    journal_ranking_df.issn,
                    F.regexp_replace(dataset.journal_info.issn, "-", ""),
                )
                | F.array_contains(
                    journal_ranking_df.issn,
                    F.regexp_replace(dataset.journal_info.alternative_issn, "-", ""),
                )
            )
            & (
                journal_ranking_df.jr_year
                == F.when(dataset.year > max_jr_year, max_jr_year).otherwise(
                    dataset.year
                )
            ),
            how="left",
        )

        initial_columns = dataset.columns

        # Update the json and json.journal_info structs with new fields
        dataset = dataset.withColumn(
            "journal_info",
            F.struct(
                    *[f"journal_info.{field}" for field in dataset.select("journal_info.*").columns],
                    F.col("sjr"),
                    F.col("h_index"),
                    F.col("sjr_quartile"),
                    F.col("region"),
                    F.col("country"),
                    F.col("publisher"),
                    F.split(F.col("coverage"), ", ").alias("coverage"),
                    F.split(F.col("categories"), "; ").alias("categories"),
                    F.split(F.col("areas"), "; ").alias("areas"),
            ),
        ).select(*initial_columns)
        return dataset
