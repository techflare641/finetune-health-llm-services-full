from ingestor.extractors.text import html2md, sliding_window_list
from pyspark.ml import Transformer
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.ml.param.shared import (
    HasInputCol,
    HasInputCols,
    HasOutputCol,
    HasOutputCols,
)
from pyspark.ml.util import DefaultParamsWritable
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, MapType, StringType


class SlidingTextSplitter(
    Transformer, HasInputCol, HasOutputCols, DefaultParamsWritable
):
    def __init__(
        self,
        inputCol="text",
        outputCols=["text", "segmentId"],
    ):
        super(SlidingTextSplitter, self).__init__()
        self._set(
            inputCol=inputCol,
            outputCols=outputCols,
        )

    def setInputCol(self, value):
        return self._set(inputCol=value)

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def _transform(self, df):
        textInputCol = self.getInputCol()
        textOutputCol, segmentIdOutputCol, startIndexOutputCol = self.getOutputCols()

        sliding_window_udf = F.udf(
            sliding_window_list, MapType(IntegerType(), StringType())
        )
        return df.select(
            "*",
            F.posexplode(sliding_window_udf(textInputCol)).alias(
                segmentIdOutputCol, startIndexOutputCol, textOutputCol
            ),
        )


class IDTimestampAdder(Transformer, HasInputCols, HasOutputCols, DefaultParamsWritable):
    idPrefix = Param(
        Params._dummy(), "idPrefix", "Prefix for id fields", TypeConverters.toString
    )

    def __init__(
        self,
        inputCols=["text"],
        outputCols=["id", "timestamp", "year"],
        selects=["file_path"],
        metadata=[],
        idPrefix=None,
        idCol=None,
    ):
        super(IDTimestampAdder, self).__init__()
        self._set(
            inputCols=inputCols,
            outputCols=outputCols,
            idPrefix=idPrefix,
        )
        self.selects = selects
        self.metadata = metadata
        self.idCol = idCol

    def setInputCols(self, value):
        return self._set(inputCols=value)

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def setSelects(self, value):
        self.selects = value
        return self

    def getSelects(self):
        return self.selects if self.selects else []

    def setMetaData(self, value):
        self.metadata = value
        return self

    def getMetaData(self):
        return self.metadata if self.metadata else []

    def setIdPrefix(self, value):
        return self._set(idPrefix=value)

    def getIdPrefix(self):
        return self.getOrDefault(self.idPrefix)

    def _transform(self, dataset):
        (
            textInputCol,
            filenameInputCol,
            segmentIdInputCol,
            lastModificationInputCol,
        ) = self.getInputCols()
        idOutputCol, timestampCol, yearCol = self.getOutputCols()
        selects = self.getSelects()
        idPrefix = self.getIdPrefix()
        metadata = self.getMetaData()
        if metadata:
            metaCols = []
            for meta in metadata:
                metaCols += [F.lit(meta), F.col(meta)]
        if idPrefix:
            idPrefix += "_"
        else:
            idPrefix = ""
        if metadata:
            selects.append(F.create_map(*metaCols).alias("meta"))
        idCol = self.idCol
        if idCol is not None:
            idCol = idCol.alias(idOutputCol)
        else:
            idCol = F.concat(
                F.lit(idPrefix),
                F.regexp_replace(
                    F.regexp_extract(filenameInputCol, r"/([^/]+?)(\.[^.]*$|$)", 1),
                    '[_\.\s/*?<>|:"\\,]+',
                    "-",
                ),
                F.lit("_"),
                F.col(segmentIdInputCol),
            ).alias(idOutputCol)
        return dataset.select(
            *selects,
            F.col(textInputCol),
            F.to_timestamp(lastModificationInputCol).alias(timestampCol),
            F.year(lastModificationInputCol).alias(yearCol),
            idCol,
        )


class HTML2MDConverter(Transformer, HasInputCol, HasOutputCol, DefaultParamsWritable):
    def __init__(
        self,
        inputCol="text",
        outputCol="text",
    ):
        super(HTML2MDConverter, self).__init__()
        self._set(
            inputCol=inputCol,
            outputCol=outputCol,
        )

    def setInputCol(self, value):
        return self._set(inputCol=value)

    def setOutputCol(self, value):
        return self._set(outputCol=value)

    def _transform(self, df):
        textInputCol = self.getInputCol()
        mdOutputCol = self.getOutputCol()

        html2md_udf = F.udf(html2md, StringType())
        return df.withColumn(
            mdOutputCol,
            html2md_udf(textInputCol),
        )
