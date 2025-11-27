from pyspark.ml import Transformer
from pyspark.ml.param import Param, Params
from pyspark.ml.param.shared import HasInputCol, HasOutputCol, HasOutputCols
from pyspark.ml.util import DefaultParamsWritable
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType


class JsonParser(Transformer, HasInputCol, HasOutputCol, DefaultParamsWritable):
    schema = Param(Params._dummy(), "schema", "JSON schema to parse the JSON strings")

    def __init__(self, inputCol="file_content", outputCol="json", schema=None):
        super(JsonParser, self).__init__()
        self._set(inputCol=inputCol, outputCol=outputCol, schema=schema)

    def setInputCol(self, value):
        return self._set(inputCol=value)

    def setOutputCol(self, value):
        return self._set(outputCol=value)

    def setSchema(self, value):
        return self._set(schema=value)

    def getSchema(self):
        return self.getOrDefault(self.schema)

    def _transform(self, dataset):
        textInputCol = self.getInputCol()
        textOutputCol = self.getOutputCol()
        schema = self.getSchema()
        return dataset.withColumn(
            textOutputCol, F.from_json(textInputCol, schema=schema)
        )


class JsonArrayExtractor(
    Transformer, HasInputCol, HasOutputCols, DefaultParamsWritable
):
    def __init__(self, inputCol="text", outputCols=["text", "segmentId"]):
        super(JsonArrayExtractor, self).__init__()
        self._set(inputCol=inputCol, outputCols=outputCols)

    def setInputCol(self, value):
        return self._set(inputCol=value)

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def _transform(self, dataset):
        textInputCol = self.getInputCol()
        textOutputCol, segmentIdOutputCol = self.getOutputCols()
        return dataset.select(
            "last_modification",
            "file_path",
            F.posexplode(textInputCol).alias(segmentIdOutputCol, textOutputCol),
        )
