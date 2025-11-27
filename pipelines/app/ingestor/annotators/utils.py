from pyspark.ml import Transformer
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.ml.param.shared import HasInputCols, HasOutputCol
from pyspark.sql import functions as F


class Repartitioner(Transformer):
    partitions_count = Param(
        Params._dummy(), "partitions_count", "partitions count", TypeConverters.toInt
    )

    def __init__(self, partitions_count=None):
        super(Repartitioner, self).__init__()
        self._set(
            partitions_count=partitions_count,
        )

    def getPartitionsCount(self):
        return self.getOrDefault(self.partitions_count)

    def _transform(self, dataset):
        partitions_count = self.getPartitionsCount()
        if not partitions_count:
            partitions_count = dataset.rdd.getNumPartitions()
        if not partitions_count:
            return dataset
        return dataset.repartition(partitions_count)


class IdAppender(Transformer, HasInputCols, HasOutputCol):
    def __init__(self, inputCols=["id", "segment_id"], outputCol="id"):
        super(IdAppender, self).__init__()
        self._set(inputCols=inputCols, outputCol=outputCol)

    def _transform(self, dataset):
        idCol, segmentIdCol = self.getInputCols()
        outCol = self.getOutputCol()
        return dataset.withColumn(
            outCol, F.concat(F.col(idCol), F.lit("_"), F.col(segmentIdCol))
        )


class EmbedTextMaker(Transformer, HasInputCols, HasOutputCol):
    def __init__(self, inputCols=["split_text", "section"], outputCol="text"):
        super(EmbedTextMaker, self).__init__()
        self._set(inputCols=inputCols, outputCol=outputCol)

    def _transform(self, dataset):
        text_col, section_col = self.getInputCols()
        outCol = self.getOutputCol()
        return dataset.withColumn(
            outCol,
            F.concat(
                F.regexp_replace(F.col(section_col), "_", " "),
                F.lit(": "),
                F.col(text_col),
            ),
        )


class Renamer(Transformer, HasInputCols, HasOutputCol):
    def __init__(self, selects=[]):
        super(Renamer, self).__init__()
        self.selects = selects

    def getSelects(self):
        return self.selects if self.selects else []

    def _transform(self, dataset):
        selects = self.getSelects()
        return dataset.select("*", *selects)
