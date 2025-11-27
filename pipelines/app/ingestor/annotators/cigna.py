from itertools import chain

import pandas
from pyspark.ml import Transformer
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.ml.param.shared import HasInputCols, HasOutputCols
from pyspark.ml.util import DefaultParamsWritable
from pyspark.sql import functions as F


class CignaMetaDataAdder(
    Transformer, HasInputCols, HasOutputCols, DefaultParamsWritable
):
    dirLabel = Param(
        Params._dummy(),
        "dirLabel",
        "label for directory like state",
        TypeConverters.toString,
    )
    fileLabel = Param(
        Params._dummy(),
        "fileLabel",
        "label for filename like plan name",
        TypeConverters.toString,
    )
    shouldAddToText = Param(
        Params._dummy(),
        "shouldAddToText",
        "Should add metadata to Text",
        TypeConverters.toBoolean,
    )

    def __init__(
        self,
        inputCols=["path", "text"],
        outputCols=["dir", "file", "text"],
        fileLabel="file",
        dirLabel="dir",
        shouldAddToText=False,
    ):
        super(CignaMetaDataAdder, self).__init__()
        self._set(
            inputCols=inputCols,
            outputCols=outputCols,
            fileLabel=fileLabel,
            dirLabel=dirLabel,
            shouldAddToText=shouldAddToText,
        )

    def setInputCols(self, value):
        return self._set(inputCol=value)

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def setShouldAddToText(self, value):
        return self._set(shouldAddToText=value)

    def getShouldAddToText(self):
        return self.getOrDefault(self.shouldAddToText)

    def getDirLabel(self):
        return self.getOrDefault(self.dirLabel)

    def setDirLabel(self, value):
        return self._set(dirLabel=value)

    def getFileLabel(self):
        return self.getOrDefault(self.fileLabel)

    def setFileLabel(self, value):
        return self._set(fileLabel=value)

    def _transform(self, dataset):
        pathInputCol, textInputCol = self.getInputCols()
        dirCol, fileCol, textOutputCol = self.getOutputCols()
        shouldAddToText = self.getShouldAddToText()
        dirLabel = self.getDirLabel()
        fileLabel = self.getFileLabel()

        states_codes = {}
        states_records = pandas.read_csv("/app/data/usa_states.csv").to_dict(
            orient="records"
        )
        for record in states_records:
            states_codes[record["Abbreviation"]] = record["State"]
        states_mapping = F.create_map([F.lit(x) for x in chain(*states_codes.items())])

        path_splits = F.split(pathInputCol, "/")
        df = dataset.select(
            "*",
            F.upper(F.element_at(path_splits, -2)).alias("temp_dir_name"),
            F.regexp_replace(F.element_at(path_splits, -1), "-|(\.pdf)", " ").alias(
                fileCol
            ),
        )

        df = df.withColumn("temp_state_code", states_mapping[F.col("temp_dir_name")])

        df = df.withColumn(
            dirCol,
            F.when(
                F.col("temp_state_code").isNull(),
                F.col("temp_dir_name"),
            ).otherwise(F.col("temp_state_code")),
        )

        if shouldAddToText:
            df = df.withColumn(
                textOutputCol,
                F.concat(
                    F.lit(f"{dirLabel}: "),
                    F.col(dirCol),
                    F.lit(f"\n{fileLabel}: "),
                    F.col(fileCol),
                    F.lit("\n\n"),
                    F.col(textInputCol),
                ),
            )

        return df
