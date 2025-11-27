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
from pyspark.sql import DataFrame

from typing import Dict
from helpers.logs import logger


class JslMedicalResearchXMLArticleExtractor(
    Transformer, HasInputCol, HasOutputCols, DefaultParamsWritable
):
    source = Param(
        Params._dummy(),
        "source",
        "Source of article like PubMed, Medrxiv, BioRxiv ...",
        TypeConverters.toString,
    )

    selects = Param(
        Params._dummy(), "selects", "Select fields", TypeConverters.toListString
    )

    def __init__(
        self,
        inputCol="article_id",
        outputCols=["id", "timestamp"],
        selects=["meta"],
    ):
        super(JslMedicalResearchXMLArticleExtractor, self).__init__()
        self._set(
            inputCol=inputCol,
            outputCols=outputCols,
            selects=selects,
        )

    def setSource(self, value):
        return self._set(source=value)

    def getSource(self):
        return self.getOrDefault(self.source)

    def setSelects(self, value):
        return self._set(selects=value)

    def getSelects(self):
        return self.getOrDefault(self.selects)

    def setInputCol(self, value):
        return self._set(inputCol=value)

    def getInputCol(self):
        return self.getOrDefault(self.inputCol)

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def getOutputCols(self):
        return self.getOrDefault(self.outputCols)

    def _transform(self, dataset):
        articleIdInputCol = self.getInputCol()
        (
            idOutputCol,
            sectionTitleOutputCol,
            sectionTypeOutputCol,
            timestampCol,
        ) = self.getOutputCols()

        source = self.getSource()

        dataset = dataset.select(
            *self.getSelects(),
            F.concat(
                F.lit(source),
                F.col(articleIdInputCol),
                F.lit("_abstract"),
            ).alias(idOutputCol),
            F.lit("Abstract").alias(sectionTitleOutputCol),
            F.lit("ABSTRACT").alias(sectionTypeOutputCol),
            F.current_timestamp().alias(timestampCol),
        )
        return dataset


class JslSplitsExtractor(
    Transformer, HasInputCols, HasOutputCols, DefaultParamsWritable
):
    merge_description = Param(
        Params._dummy(),
        "merge_description",
        "should merge description to text before embedding.",
        TypeConverters.toBoolean,
    )

    merge_meta_info = Param(
        Params._dummy(),
        "merge_meta_info",
        "should merge split metadata.",
        TypeConverters.toBoolean,
    )

    def __init__(
        self,
        inputCols=["splits", "meta_info", "file_path", "last_modification"],
        outputCols=["id", "text", "original_text", "timestamp", "meta_info", "year"],
        merge_description=False,
        merge_meta_info=False,
    ):
        super(JslSplitsExtractor, self).__init__()
        self._set(
            inputCols=inputCols,
            outputCols=outputCols,
            merge_description=merge_description,
            merge_meta_info=merge_meta_info,
        )

    def setMergeDescription(self, value):
        return self._set(merge_description=value)

    def shouldMergeDescription(self):
        return self.getOrDefault(self.merge_description)

    def setMergeMetaInfo(self, value):
        return self._set(merge_meta_info=value)

    def shouldMergeMetaInfo(self):
        return self.getOrDefault(self.merge_meta_info)

    def setInputCols(self, value):
        return self._set(inputCols=value)

    def getInputCols(self):
        return self.getOrDefault(self.inputCols)

    def setOutputCols(self, value):
        return self._set(outputCols=value)

    def getOutputCols(self):
        return self.getOrDefault(self.outputCols)

    def _transform(self, dataset):
        (
            splitsInputCol,
            metaInfoInputCol,
            filenameInputCol,
            lastModificationInputCol,
        ) = self.getInputCols()
        (
            idOutputCol,
            textOutputCol,
            originalTextOutputCol,
            timestampCol,
            metaInfoOutputCol,
            yearOutputCol,
        ) = self.getOutputCols()

        dataset = dataset.select(
            "*", F.posexplode(splitsInputCol).alias("split_index", "split")
        )

        split_id_field = "split.meta_info.id"
        idCol = F.when(
            F.col(split_id_field).isNotNull(), F.col(split_id_field)
        ).otherwise(
            F.concat(
                F.regexp_replace(
                    F.regexp_extract(filenameInputCol, r"/([^/]+?)(\.[^.]*$|$)", 1),
                    '[_\.\s/*?<>|:"\\,]+',
                    "-",
                ),
                F.lit("-"),
                F.col("split_index"),
            )
        )
        titleCol = F.regexp_replace(
            "split.description", "^This text is about |\\.+$", ""
        ).alias("title")

        if self.shouldMergeDescription():
            textCol = F.concat("split.description", F.lit(" "), "split.text")
        else:
            textCol = F.col("split.text")

        if self.shouldMergeMetaInfo():
            metaInfoCol = F.struct(
                f"{metaInfoInputCol}.*",
                F.col("split.meta_info").alias("split_info"),
                titleCol,
            )
        else:
            metaInfoCol = F.struct(f"{metaInfoInputCol}.*", titleCol)
        dataset = dataset.select(
            filenameInputCol,
            idCol.alias(idOutputCol),
            F.col("split.text").alias(originalTextOutputCol),
            textCol.alias(textOutputCol),
            metaInfoCol.alias(metaInfoOutputCol),
            F.to_timestamp(lastModificationInputCol).alias(timestampCol),
            F.year(lastModificationInputCol).alias(yearOutputCol),
        )
        return dataset


class JslDrugLeafletExtractor(Transformer):
    def __init__(self):
        super().__init__()

    def create_map_from_struct(self, df, col_name, skips=[]):
        fields = df.schema[col_name].dataType.names
        kv_pairs = []
        for field in fields:
            if field in skips:
                continue
            kv_pairs.append(F.lit(field))
            kv_pairs.append(F.col(f"{col_name}.{field}"))
        return F.create_map(kv_pairs)

    def _transform(self, dataset):
        sectionLabel = "section"
        textLabel = "original_text"
        metaFields = ["openfda", "version", "effective_time", "id", "set_id"]
        dataset = dataset.select(
            "*", F.posexplode("json.results").alias("pos", "results")
        )
        dataset = dataset.select(
            "*",
            F.explode(
                self.create_map_from_struct(dataset, "results", metaFields)
            ).alias(sectionLabel, textLabel),
        )
        dataset = dataset.filter(F.col(textLabel).isNotNull())

        idCol = F.concat(
            F.regexp_extract(F.col("file_path"), r"([^/]+)\.json$", 1),
            F.lit("_"),
            F.col("pos"),
            F.lit("_"),
            F.col(sectionLabel),
        )
        metaCol = F.struct(*[F.col(f"results.{f}").alias(f) for f in metaFields])
        textCol = F.array_join(textLabel, ", ")

        labelFields = [
            "openfda.generic_name",
            "openfda.substance_name",
            "openfda.brand_name",
            "openfda.manufacturer_name",
            "active_ingredient",
            "inactive_ingredient",
        ]
        labelsCol = F.flatten(
            F.array(
                *[
                    F.when(
                        F.col(f"results.{f}").isNotNull(), F.col(f"results.{f}")
                    ).otherwise(F.lit([]))
                    for f in labelFields
                ],
            )
        )

        # deduplicate labels

        dataset = dataset.select(
            idCol.alias("id"),
            "file_path",
            F.col(sectionLabel),
            textCol.alias(textLabel),
            F.current_timestamp().alias("timestamp"),
            metaCol.alias("meta"),
            labelsCol.alias("labels"),
        )
        return dataset


class JslDrugLeafletSectionsExtractor(
    Transformer, HasInputCol, HasOutputCol, DefaultParamsWritable
):
    def __init__(self, inputCol="json", outputCol="text"):
        super(JslDrugLeafletSectionsExtractor, self).__init__()
        self._set(inputCol=inputCol, outputCol=outputCol)

    def setInputCol(self, value):
        return self._set(inputCol=value)

    def setOutputCol(self, value):
        return self._set(outputCol=value)

    def create_map_from_struct(self, df, col_name, skips=[]):
        fields = df.schema[col_name].dataType.names
        kv_pairs = []
        for field in fields:
            if field in skips:
                continue
            kv_pairs.append(F.lit(field))
            kv_pairs.append(F.col(f"{col_name}.{field}"))
        return F.create_map(kv_pairs)

    def _transform(self, dataset):
        inputCol = self.getInputCol()
        outputCol = self.getOutputCol()
        dataset = dataset.select(
            "last_modification",
            "file_path",
            F.posexplode(inputCol).alias("id", "section_info"),
        )
        dataset = dataset.select(
            "id",
            "last_modification",
            "file_path",
            F.col("section_info.field_name").alias("field_name"),
            F.col("section_info.definition").alias("definition"),
        )

        dataset = dataset.withColumn(
            outputCol, F.regexp_replace(F.col("field_name"), "_", " ")
        )
        dataset.show(5)
        return dataset


class JslSemanticScholarExtractor(Transformer, DefaultParamsWritable):
    schema = Param(
        Params._dummy(), "schema", "Output schema for JslSemanticScholarExtractor"
    )
    dataset_type = Param(
        Params._dummy(),
        "dataset_type",
        "SemanticScholar Dataset Type eg: papers, authors, s2orc",
    )
    delete_mode = Param(Params._dummy(), "delete_mode", "Delete mode flag")

    def __init__(self, schema=None, dataset_type=None, delete_mode=False):
        super(JslSemanticScholarExtractor, self).__init__()
        self._set(schema=schema, dataset_type=dataset_type, delete_mode=delete_mode)

    def setSchema(self, value):
        return self._set(schema=value)

    def getSchema(self):
        return self.getOrDefault(self.schema)

    def setDatasetType(self, value):
        return self._set(dataset_type=value)

    def getDatasetType(self):
        return self.getOrDefault(self.dataset_type)

    def setDeleteMode(self, value: bool):
        return self._set(delete_mode=value)

    def getDeleteMode(self):
        return self.getOrDefault(self.delete_mode)

    def verify_deletion_df(self, df: DataFrame):
        if len(df.columns) != 2:
            raise ValueError(
                "It doesn't look like a deletion df!"
                f"Deletion df must contain exactly 2 cols it has {len(df.columns)}"
            )

    def get_paper_sources(self, row: Dict):
        sources = []

        # for PubMed
        if (
            row.get("is_PubMed")
            or row.get("externalids", {}).get("PubMed")
            or row.get("externalids", {}).get("PubMedCentral")
            or row.get("added_from") == "PubMed"
        ):
            sources.append("PubMed")

        # for MDPI
        if (
            row.get("is_MDPI")
            or row.get("publisher")
            in ["Multidisciplinary Digital Publishing Institute (MDPI)", "MDPI AG"]
            or row.get("added_from") == "MDPI"
        ):
            sources.append("MDPI")

        # for medRxiv
        if (
            row.get("is_medRxiv")
            or (row.get("publicationvenue_name") or "").lower() == "medrxiv"
            or row.get("added_from") == "Medrxiv"
        ):
            sources.append("medRxiv")

        # for bioRxiv
        if (
            row.get("is_bioRxiv")
            or (row.get("publicationvenue_name") or "").lower() == "biorxiv"
            or row.get("added_from") == "BioRxiv"
        ):
            sources.append("bioRxiv")
        return sources

    def parse_papers_row(self, row):
        row = row.asDict(recursive=True)

        output_json = {
            "article_id": row["corpusid"],
            "title": row.get("title"),
            "alternative_article_ids": (
                [
                    {"idtype": k, "value": v}
                    for k, v in row["externalids"].items()
                    if v is not None
                ]
                if row.get("externalids")
                else []
            ),
            "date": row.get("publicationdate"),
            "year": row["year"] if row.get("year") else "0001",
            "article_types": row.get("publicationtypes"),
            "sources": self.get_paper_sources(row),
            "added_from": row.get("added_from"),
            "summary": row.get("tldr"),
            "text": row.get("abstract"),
            "section_title": "Abstract",
            "section_type": "ABSTRACT",
            "authors": (
                [
                    {
                        "name": author.get("name"),
                        "affiliations": author.get("affiliations") or [],
                    }
                    for author in row.get("authors") or []
                ]
            ),
            "journal_info": {
                "fulljournalname": row.get("publicationvenue_name"),
                "issn": row.get("publicationvenue_issn"),
                "pages": (
                    row["journal"].get("pages")
                    if "journal" in row and row["journal"]
                    else None
                ),
                "volume": (
                    row["journal"].get("volume")
                    if "journal" in row and row["journal"]
                    else None
                ),
                "sjr": float(row["sjr"]) if row["sjr"] else None,
                "h_index": float(row["h_index"]) if row["h_index"] else None,
                "sjr_quartile": row["sjr_quartile"],
                "region": row["region"],
                "country": row["country"],
                "publisher": row["publisher"],
                "coverage": row["coverage"].split(", ") if row["coverage"] else [],
                "categories": (
                    row["categories"].split("; ") if row["categories"] else []
                ),
                "areas": row["areas"].split("; ") if row["categories"] else [],
            },
            "article_quality_indicators": {
                "referencecount": row.get("referencecount"),
                "citationcount": row.get("citationcount"),
                "influentialcitationcount": row.get("influentialcitationcount"),
                "isopenaccess": row.get("isopenaccess"),
                "domains": (
                    list(
                        set(
                            s2fieldsofstudy["category"]
                            for s2fieldsofstudy in row["s2fieldsofstudy"]
                        )
                    )
                    if "s2fieldsofstudy" in row and row["s2fieldsofstudy"]
                    else []
                ),
            },
            "mesh_terms": row.get("mesh_terms"),
            "substances": row.get("substances"),
            "keywords": row.get("keywords"),
            "references": row.get("references"),
            "meta": {
                "url": row.get("url"),
            },
        }
        return output_json

    def format_papers(self, df: DataFrame):
        is_delete_mode = self.getDeleteMode()
        output_schema = self.getSchema()

        if is_delete_mode:
            self.verify_deletion_df(df)
            return df.select(
                F.concat(F.lit("SemanticScholar"), F.col("corpusid")).alias("id")
            )

        format_row_udf = F.udf(self.parse_papers_row, output_schema)
        processed_df = df.select(
            F.col("file_path"),
            format_row_udf(F.struct(*df.columns)).alias("json"),
        )
        parsed_df = processed_df.select(F.col("file_path"), F.col("json.*"))
        # add id and timestamp col following id format in unified schema
        parsed_df = parsed_df.withColumn(
            "id",
            F.concat(F.lit("SemanticScholar"), F.col("article_id")),
        ).withColumn("timestamp", F.current_timestamp())
        return parsed_df

    def format_s2orc(self, df: DataFrame):
        is_delete_mode = self.getDeleteMode()

        if is_delete_mode:
            self.verify_deletion_df(df)
            return df.select(F.col("corpusid").alias("id"))

        df = df.select(
            F.col("file_path"),
            F.current_timestamp().alias("timestamp"),
            F.col("corpusid").alias("id"),
            F.struct(
                F.col("externalids.arxiv").alias("ArXiv"),
                F.col("externalids.mag").alias("MAG"),
                F.col("externalids.acl").alias("ACL"),
                F.col("externalids.pubmed").alias("PubMed"),
                F.col("externalids.pubmedcentral").alias("PubMedCentral"),
                F.col("externalids.dblp").alias("DBLP"),
                F.col("externalids.doi").alias("DOI"),
            ).alias("externalids"), # rename the ids field to make consistent
            "full_text",
            "source",
        )
        return df

    def format_authors(self, df: DataFrame):
        is_delete_mode = self.getDeleteMode()

        if is_delete_mode:
            self.verify_deletion_df(df)
            return df.select(F.col("authorid").alias("id"))

        df = df.select(
            F.col("file_path"),
            F.current_timestamp().alias("timestamp"),
            F.col("authorid").alias("id"),
            "externalids",
            "url",
            "name",
            "aliases",
            "affiliations",
            "homepage",
            "papercount",
            "citationcount",
            F.col("hindex").alias("h_index"),
        )
        return df

    def format_citations(self, df: DataFrame):
        is_delete_mode = self.getDeleteMode()

        if is_delete_mode:
            self.verify_deletion_df(df)
            return df.select(F.col("citationid").alias("id"))

        df = df.select(
            F.col("file_path"),
            F.col("citationid").alias("id"),
            "citedcorpusid",
            "citingcorpusid",
            "contexts",
            F.to_json(F.col("intents")).alias("intents"),
            "isinfluential",
        )
        return df

    def format_abstracts(self, df: DataFrame):
        is_delete_mode = self.getDeleteMode()
        if is_delete_mode:
            self.verify_deletion_df(df)
            return df.select(F.concat(F.lit("SemanticScholar"), F.col("corpusid")).alias("id"))
        raise Exception("Only deletion is allowed for the 'abstracts' dataset!")

    def _transform(self, df: DataFrame):
        dataset_type = self.getDatasetType()

        logger.debug(f"DatasetType : {dataset_type}")
        if dataset_type == "authors":
            return self.format_authors(df)
        if dataset_type == "citations":
            return self.format_citations(df)
        if dataset_type == "s2orc":
            return self.format_s2orc(df)
        if dataset_type == "abstracts":
            return self.format_abstracts(df)
        else:
            return self.format_papers(df)


class CustomKBArticlesExtractor(Transformer):
    def __init__(self):
        super().__init__()

    def _transform(self, dataset):
        dataset = (
            dataset.select("*", F.explode("json").alias("splits"))
            .select(
                "splits.*", F.col("file_path"), F.current_timestamp().alias("timestamp")
            )
            .withColumnRenamed("split_id", "id")
            .withColumn("year", F.split(F.col("date"), "-")[0].cast("integer"))
        )
        if "original_text" not in dataset.columns:
            dataset = dataset.withColumn("original_text", F.lit(None))
        return dataset
