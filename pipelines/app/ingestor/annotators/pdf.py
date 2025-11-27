import json

from ingestor.extractors.pdf import parse_pdf, parse_splits
from pyspark.ml import Transformer
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.ml.param.shared import HasInputCol, HasOutputCols
from pyspark.ml.util import DefaultParamsWritable
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StringType


class PdfExtractor(Transformer, HasInputCol, HasOutputCols, DefaultParamsWritable):
    mode = Param(
        Params._dummy(), "mode", "one of auto, ocr, text", TypeConverters.toString
    )

    def __init__(
        self,
        spark,
        inputCol="content",
        outputCols=[
            "texts",
            "page_index",
            "start_index",
            "start_doc_index",
            "ocr_metadata",
            "segment_id",
        ],
        mode="auto",
    ):
        super(PdfExtractor, self).__init__()
        self._set(
            inputCol=inputCol,
            outputCols=outputCols,
            mode=mode,
        )
        spark.sparkContext.addFile("tessdata", recursive=True)

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def getMode(self):
        return self.getOrDefault(self.mode)

    def _transform(self, df):
        mode = self.getMode()
        textInputCol = self.getInputCol()
        (
            textOutputCol,
            pageNumberOutputCol,
            startIndexOutputCol,
            startDocIndexOutputCol,
            ocrMetadataOutputCol,
            segmentIdOutoutCol,
        ) = self.getOutputCols()

        pdf_ocr_udf = F.udf(parse_pdf, ArrayType(ArrayType(StringType())))
        spliter_udf = F.udf(parse_splits, ArrayType(ArrayType(StringType())))

        df = df.withColumn("ocr_temp", pdf_ocr_udf(textInputCol))

        df = df.withColumn("pages", F.col("ocr_temp").getItem(0)).withColumn(
            "metadata", F.col("ocr_temp").getItem(1).getItem(0)
        )

        df = df.select(
            "*",
            F.posexplode(spliter_udf(F.col("pages"), F.col("metadata"))).alias(
                segmentIdOutoutCol, "temp_explode"
            ),
        )

        return df.select(
            "*",
            F.col("temp_explode").getItem(0).alias(pageNumberOutputCol),
            F.col("temp_explode").getItem(1).alias(startIndexOutputCol),
            F.col("temp_explode").getItem(2).alias(startDocIndexOutputCol),
            F.col("temp_explode").getItem(3).alias(textOutputCol),
            F.col("temp_explode").getItem(4).alias(ocrMetadataOutputCol),
        )
