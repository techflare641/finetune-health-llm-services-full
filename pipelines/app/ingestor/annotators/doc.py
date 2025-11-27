from ingestor.extractors.doc import extract_doc
from pyspark.ml import Transformer
from pyspark.ml.param.shared import HasInputCol, HasOutputCols
from pyspark.ml.util import DefaultParamsWritable
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


class DocExtractor(Transformer, HasInputCol, HasOutputCols, DefaultParamsWritable):
    def __init__(
        self,
        inputCol="content",
        outputCols=[
            "texts",
        ],
    ):
        super(DocExtractor, self).__init__()
        self._set(
            inputCol=inputCol,
            outputCols=outputCols,
        )

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def extract_text(self, inputCol):
        def extract(docx):
            return extract_doc(docx=docx)

        spliter_udf = F.udf(extract, StringType())
        return spliter_udf(inputCol)

    def getSelects(self):
        return self.selects if self.selects else []

    def _transform(self, df):
        textInputCol = self.getInputCol()
        (textOutputCol,) = self.getOutputCols()

        return df.select(
            "*",
            self.extract_text(textInputCol).alias(textOutputCol),
        )
