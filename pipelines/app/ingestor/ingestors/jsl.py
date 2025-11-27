from abc import abstractmethod
from typing import Iterable
from ingestor.elastic_utils import get_mapping_for_clinical_guidelines_specialties
from ingestor.annotators import (
    CustomKBArticlesExtractor,
    EmbedTextMaker,
    IdAppender,
    JslMedicalResearchXMLArticleExtractor,
    JslDrugLeafletExtractor,
    JslDrugLeafletSectionsExtractor,
    JslSemanticScholarExtractor,
    JslSplitsExtractor,
    JsonParser,
    XMLParser,
    JournalRankingAppender,
    SlidingTextSplitter,
    Transformer,
    Repartitioner,
)
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    FloatType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)
import time
import json
import shutil
from .json import JsonIngestor
from .base import BaseIngestor, get_data_loader

from dotenv import load_dotenv
from pathlib import Path
import os
from dotenv import load_dotenv
from ingestor.utils import print_df
from helpers.logs import logger
from helpers.elastic_utils import get_es_client
from helpers.dataloader import S3DataLoader
from ingestor.extractors.specialty_docs import (
    process_file, bulk_index_partition)
from ingestor.annotators.specialty_docs import (
    CreateAvailableSpecialtiesIndex,
    RecreateSpecialtyIndices, GetDownloadedFiles
)

load_dotenv()

class JslBaseIngestor(JsonIngestor):
    @property
    @abstractmethod
    def schema(self):
        pass

    @property
    def extractors(self) -> Iterable[Transformer]:
        return [
            JsonParser()
            .setSchema(self.schema)
            .setInputCol("file_content")
            .setOutputCol("json"),
        ]


class JslMedicalResearchIngestor(BaseIngestor):
    @property
    def function_name(self):
        return "medical_research"

    @property
    def ingestion_fields(self):
        fields = super().ingestion_fields + [
            "title",
            "summary",
            "article_id",
            "alternative_article_ids",
            "keywords",
            "authors",
            "article_types",
            "added_from",
            "sources",
            "date",
            "species",
            "section_title",
            "section_type",
            "journal_info",
            "article_quality_indicators",
            "mesh_terms",
            "substances",
            "references",
        ]
        return fields

    def save_full_text(self, df, full_text_index_name, delete_mode=False):
        if delete_mode:
            full_text_df = df.select("id")
        else:
            full_text_df = df.filter(
                F.col("text").isNull() | F.col("full_text").isNotNull()
            )
            # format for full_text index
            full_text_df = (
                full_text_df.select([*self.ingestion_fields, "full_text"])
                .drop("text")
                .drop("section_title")
                .drop("section_type")
            )
            if "embedding" in full_text_df.columns:
                full_text_df = full_text_df.drop("embedding")

        if self.settings.test_mode:
            full_text_df.show(n=2)
        self.save(full_text_df, full_text_index_name, delete_mode)

    @property
    def schema(self):
        return StructType(
            [
                StructField("title", StringType()),
                StructField("article_id", StringType()),
                StructField(
                    "alternative_article_ids",
                    ArrayType(
                        StructType(
                            [
                                StructField("idtype", StringType()),
                                StructField("value", StringType()),
                            ]
                        )
                    ),
                ),
                StructField("keywords", ArrayType(StringType())),
                StructField("date", StringType()),
                StructField("year", StringType()),
                StructField("article_types", ArrayType(StringType())),
                StructField("added_from", StringType()),
                StructField("sources", ArrayType(StringType())),
                StructField("species", ArrayType(StringType())),
                StructField("summary", StringType()),
                StructField("text", StringType()),
                StructField("full_text", StringType()),
                StructField(
                    "authors",
                    ArrayType(
                        StructType(
                            [
                                StructField("name", StringType()),
                                StructField("affiliations", ArrayType(StringType())),
                                StructField("papercount", IntegerType()),
                                StructField("citationcount", IntegerType()),
                                StructField("h_index", FloatType()),
                            ]
                        )
                    ),
                ),
                StructField(
                    "journal_info",
                    StructType(
                        [
                            StructField("fulljournalname", StringType()),
                            StructField("issn", StringType()),
                            StructField("alternative_issn", StringType()),
                            StructField("volume", StringType()),
                            StructField("pages", StringType()),
                            StructField("sjr", FloatType()),
                            StructField("h_index", FloatType()),
                            StructField("sjr_quartile", StringType()),
                            StructField("region", StringType()),
                            StructField("country", StringType()),
                            StructField("publisher", StringType()),
                            StructField("coverage", ArrayType(StringType())),
                            StructField("categories", ArrayType(StringType())),
                            StructField("areas", ArrayType(StringType())),
                        ]
                    ),
                ),
                StructField(
                    "mesh_terms",
                    ArrayType(
                        StructType(
                            [
                                StructField("descriptor_name", StringType()),
                                StructField("descriptor_id", StringType()),
                                StructField("is_major_topic", BooleanType()),
                                StructField(
                                    "qualifiers",
                                    ArrayType(
                                        StructType(
                                            [
                                                StructField(
                                                    "qualifier_name", StringType()
                                                ),
                                                StructField(
                                                    "qualifier_id", StringType()
                                                ),
                                                StructField(
                                                    "is_major_topic", BooleanType()
                                                ),
                                            ]
                                        )
                                    ),
                                ),
                            ]
                        )
                    ),
                ),
                StructField(
                    "substances",
                    ArrayType(
                        StructType(
                            [
                                StructField("reg_num", StringType()),
                                StructField("substance_name", StringType()),
                                StructField("ui", StringType()),
                            ]
                        )
                    ),
                ),
                StructField(
                    "meta",
                    StructType(
                        [
                            StructField("pub_date", StringType()),
                            StructField("epub_date", StringType()),
                            StructField("pmc_release_date", StringType()),
                            StructField("accepted_date", StringType()),
                            StructField("url", StringType()),
                        ]
                    ),
                ),
                # SemanticScholar Specific
                StructField(
                    "article_quality_indicators",
                    StructType(
                        [
                            StructField("referencecount", IntegerType()),
                            StructField("citationcount", IntegerType()),
                            StructField("influentialcitationcount", IntegerType()),
                            StructField("isopenaccess", BooleanType()),
                            StructField("domains", ArrayType(StringType())),
                        ]
                    ),
                ),
                StructField(
                    "references",
                    ArrayType(
                        StructType(
                            [
                                StructField(
                                    "article_ids",
                                    ArrayType(
                                        StructType(
                                            [
                                                StructField("idtype", StringType()),
                                                StructField("value", StringType()),
                                            ]
                                        )
                                    ),
                                ),
                                StructField("citation", StringType()),
                            ]
                        )
                    ),
                ),
            ]
        )


class JslMedicalResearchXMLBaseIngestor(JslMedicalResearchIngestor):
    @property
    def source(self):
        raise ValueError(f"No source defined for {self.class_name}.")

    @property
    def extractors(self) -> Iterable[Transformer]:
        extractors = [
            XMLParser()
            .setSchema(self.schema)
            .setInputCols(["file_path", "file_content"])
            .setOutputCol("json")
        ]
        extractors += [
            JslMedicalResearchXMLArticleExtractor()
            .setSource(self.source)
            .setInputCol("json.article_id")
            .setOutputCols(["id", "section_title", "section_type", "timestamp"])
            .setSelects(["json.*", "file_path"])
        ]
        if self.source not in ["Medrxiv", "BioRxiv"]:
            extractors.append(JournalRankingAppender().setSpark(self.spark))
        return extractors


class JslPubmedIngestor(JslMedicalResearchXMLBaseIngestor):
    @property
    def source(self):
        return "PubMed"

    def ingest_batch(self, files, index_name=None, full_text_index_name=None):
        pmc_files = []
        pmid_files = []

        for filepath in files:
            if filepath.split("/")[-1].startswith("PMC"):
                pmc_files.append(filepath)
            else:
                pmid_files.append(filepath)

        if pmid_files:
            super().ingest_batch(pmid_files, index_name, full_text_index_name)
        if pmc_files:
            self.store_full_text_only = True
            super().ingest_batch(pmc_files, index_name, full_text_index_name)


class JslMdpiIngestor(JslMedicalResearchXMLBaseIngestor):
    @property
    def source(self):
        return "MDPI"


class JslMedRxivIngestor(JslMedicalResearchXMLBaseIngestor):
    @property
    def source(self):
        return "Medrxiv"


class JslBioRxivIngestor(JslMedicalResearchXMLBaseIngestor):
    @property
    def source(self):
        return "BioRxiv"


class JslSemanticScholarIngestor(JslMedicalResearchIngestor):
    def __init__(self, read_path, file_type=None, save_path=None, settings=None, is_custom=False, index_last_update=None):
        super().__init__(read_path, file_type, save_path, settings, is_custom, index_last_update)
        self.dataset_type = None

    def read(self, files):
        df = self.spark.read.format("parquet").load(files)
        return df.withColumn("file_path", F.input_file_name())

    @property
    def es_write_operation(self):
        return "update" if self.settings.update_metadata_only else "upsert"

    @property
    def abstract_missing_index_name(self):
        return f"{self.settings.dataset_index_prefix}-semanticscholar-abstract-missing".replace(" ", "-").lower()

    @property
    def schema(self):
        # for XML based files, "section_title", "section_type" will come from the "sections" field
        # for SemanticScholar we get it from the json output we get after formatting the row
        return (
            super()
            .schema.add("section_title", StringType())
            .add(StructField("section_type", StringType()))
        )

    @property
    def extractors(self) -> Iterable[Transformer]:
        return [
            Repartitioner(),
            (
                JslSemanticScholarExtractor()
                .setDatasetType(self.dataset_type)
                .setDeleteMode(self.is_delete_mode)
                .setSchema(self.schema)
            ),
        ]

    def save_full_text(self, df, full_text_index_name, delete_mode=False):
        """Save the full_text coming from external source papers"""

        full_text_df = df.filter(F.col("full_text").isNotNull())
        # format for full_text index
        full_text_df = (
            full_text_df.select([
                # using "article_id" instead of "corpusid" so we don't overwrite the full_text from SemanticScholar
                # It will have "corpusid" in "externalids" field, so it can be still searched by "corpusid"
                F.col("article_id").alias("id"),
                "full_text",
                "added_from",
                "externalids",
                F.col("file_path"),
                F.current_timestamp().alias("timestamp")
            ])
        )

        if self.settings.test_mode:
            full_text_df.show(n=2)
        self.save(full_text_df, full_text_index_name)

    def save_abstract_missing_papers(self, df):
        abstract_missing_df = (
            df.filter(F.col("text").isNull())
            .select([*self.ingestion_fields])
            .drop("text")
            .drop("section_title")
            .drop("section_type")
        )
        if "embedding" in abstract_missing_df.columns:
                abstract_missing_df = abstract_missing_df.drop("embedding")
        if self.settings.test_mode:
            abstract_missing_df.show(n=2)
        self.save(abstract_missing_df, self.abstract_missing_index_name)

    def remove_from_abstract_missing_index(self, df):
        df = df.select(F.concat(F.lit("SemanticScholar"), F.col("corpusid")).alias("id"))
        self.save(df, self.abstract_missing_index_name, is_delete_mode=True)

    def start(self) -> bool:
        # check if autobot is running
        update_status_file_path = f"s3://{self.settings.jsl_data_bucket}/SemanticScholar/update_status.json"
        update_status_file = S3DataLoader(read_path=update_status_file_path).get_file(update_status_file_path)
        update_status = json.load(update_status_file)
        if update_status["is_running"]:
            logger.info("SemanticScholar autobot is still running. Cannot start ingestion at the moment!")
            return True # skipped
        else:
            super().start()
            return False # not skipped

    def ingest_batch(self, files, index_name=None, full_text_index_name=None):
        # get dataset name and delete mode from the batch files
        if any(os.path.dirname(file_path).endswith("delete.parquet") for file_path in files):
            if all(os.path.dirname(file_path).endswith("delete.parquet") for file_path in files):
                self.is_delete_mode = True
            else:
                raise ValueError("Cannot mix the delete and update files in same batch!")
        elif any(os.path.dirname(file_path).endswith("update.parquet") for file_path in files):
            if all(os.path.dirname(file_path).endswith("update.parquet") for file_path in files):
                self.is_delete_mode = False
            else:
                raise ValueError("Cannot mix the update and delete files in same batch!")
        else:
            raise ValueError("Invalid files! Only files ending with update.parquet or delete.parquet are valid.")
        
        dataset_types = ["authors", "citations", "s2orc", "abstracts", "ex_added_papers", "ex_abstract_added_papers", "papers"]
        for dataset_type in dataset_types:
            if dataset_type in files[0]:
                if all(dataset_type in file_path for file_path in files):
                    self.dataset_type = dataset_type
                    break
                else:
                    raise Exception("Cannot mix different dataset files in same batch!")
        else:
            raise ValueError("Invalid files. None of the datasets type matched the filepath!")

        # get the index name for the current dataset type
        if "papers" in self.dataset_type or "abstracts" in self.dataset_type:
            # for ex_added_papers, ex_abstract_added_papers, papers and abstracts
            index_name = self.es_index_name
        else:
            dataset_index_type = "full-text" if "s2orc" in self.dataset_type else self.dataset_type
            index_name = f"{self.settings.dataset_index_prefix}-semanticscholar-{dataset_index_type}".replace(" ", "-").lower()
        
        t = time.time()
        logger.debug(
            f"Reading batch files. index_name={index_name}, read_path={self.read_path} batch_time={time.time()-t:.2f}s"
        )
        df = self.read(files)
        if self.settings.test_mode:
            print_df(df)

        logger.debug(
            f"Starting proccess. index_name={index_name} delete_mode={self.is_delete_mode} batch_time={time.time()-t:.2f}s"
        )
        if (self.dataset_type in ["authors", "citations", "s2orc", "abstracts"]) or self.is_delete_mode:
            if self.dataset_type == "abstracts" and not self.is_delete_mode:
                # to remove the abstract deleted papers from the main index
                # abstracts updates are handled through the 'papers' and 'ex_abstract_added_papers' dataset
                raise Exception("Only delete mode is accepted for 'abstracts' dataset!")
            
            self.skip_embedding = True  # No need of embedding for these datasets
            df = self.proccess(df)
            if self.settings.test_mode:
                print_df(df)
            logger.debug(
                f"Storing dataframe. index_name={index_name}, ingestor={self.class_name}, batch_time={time.time()-t:.2f}s"
            )
            self.save(df, index_name, self.is_delete_mode)

            if self.dataset_type == "papers":
                # also delete deleted papers from abstract missing index
                self.save(df, self.abstract_missing_index_name, self.is_delete_mode)
        else:
            if self.dataset_type in ["ex_added_papers", "ex_abstract_added_papers"]:
                # These datasets also contains the full_text coming from the external sources
                self.save_full_text(df, full_text_index_name)
                df = df.drop("full_text") # not needed in later stage

            if self.dataset_type == "ex_abstract_added_papers":
                logger.debug(
                    f"Removing ex_abstract_added_papers from index_name={self.abstract_missing_index_name}, batch_time={time.time()-t:.2f}s"
                )
                # remove from abstract missing index as abstract is now available
                self.remove_from_abstract_missing_index(df)

            if "abstract_changed" in df.columns:
                # default to False if abstract_changed is null
                is_abstract_changed = F.coalesce(F.col("abstract_changed"), F.lit(False))
                abstract_changed_papers_df = df.filter(is_abstract_changed)
                abstract_not_changed_papers_df = df.filter(~is_abstract_changed)

                # remove the abstract_changed papers from abstract-missing index as abstract for them is now available
                logger.debug(
                    f"Removing abstract changed from index_name={self.abstract_missing_index_name}, batch_time={time.time()-t:.2f}s"
                )
                self.remove_from_abstract_missing_index(abstract_changed_papers_df)

                # tuple of (skip_embedding, to_process_df)
                to_process_dfs = [(False, abstract_changed_papers_df), (True, abstract_not_changed_papers_df)]
            else:
                to_process_dfs = [(self.skip_embedding or self.is_delete_mode, df)]

            for skip_embedding, to_process_df in to_process_dfs:
                self.skip_embedding = skip_embedding
                logger.debug(f"skip_embedding={self.skip_embedding}")
                if not self.skip_embedding:
                    # create more partitions for better parallelism and cpu cores utilization
                    to_process_df = to_process_df.repartition(4 * self.settings.spark_cpu_cores)
                df_processed = self.proccess(to_process_df).cache()
                if self.settings.test_mode:
                    print_df(df_processed)

                logger.debug(f"Storing abstract missing papers. index_name={self.abstract_missing_index_name} batch_time={time.time()-t:.2f}s")
                self.save_abstract_missing_papers(df_processed)

                logger.debug(
                    f"Formating dataframe. index_name={index_name} batch_time={time.time()-t:.2f}s"
                )
                df = self.format(df_processed)
                if self.settings.test_mode:
                    print_df(df)
                logger.debug(
                    f"Storing dataframe. index_name={index_name}, ingestor={self.class_name}, batch_time={time.time()-t:.2f}s"
                )
                self.save(df, index_name)
                self.remove_skip_embedding_override()

                # clear the caches to free up the memory
                df_processed.unpersist()
                self.spark.catalog.clearCache()

        self.remove_skip_embedding_override()
        logger.debug(f"Batch ingestion completed. batch_time={time.time()-t:.2f}")

class JslSplitsIngestor(JslBaseIngestor):
    @property
    def text_field(self):
        return "splits"

    @property
    def splitSchema(self):
        return [
            StructField(
                self.text_field,
                ArrayType(
                    StructType(
                        [
                            StructField("text", StringType(), nullable=False),
                            StructField("description", StringType(), nullable=True),
                            StructField(
                                "meta_info", MapType(StringType(), StringType())
                            ),
                        ]
                    )
                ),
            )
        ]

    @property
    def extractors(self) -> Iterable[Transformer]:
        return super().extractors + [
            JslSplitsExtractor(
                inputCols=[
                    f"json.{self.text_field}",
                    "json.meta_info",
                    "file_path",
                    "last_modification",
                ],
                outputCols=["id", "text", "original_text", "timestamp", "meta", "year"],
                merge_description=True,
                merge_meta_info=True,
            )
        ]

    @property
    def ingestion_fields(self):
        fields = super().ingestion_fields
        fields.remove("text")
        return fields + [
            F.col("text").alias("embed_text"),
            F.col("original_text").alias("text"),
        ]


class JslDrugLeafletIngestor(JslBaseIngestor):
    @property
    def function_name(self):
        return "drugleaflets"

    @property
    def ingestion_fields(self):
        return [
            "id",
            "labels",
            "section",
            "meta",
            "timestamp",
            "file_path",
            F.col("text").alias("embed_text"),
            F.col("split_text").alias("text"),
            F.col("embeddings.embeddings").getItem(0).alias("embedding"),
        ]

    @property
    def extractors(self) -> Iterable[Transformer]:
        return [
            JsonParser()
            .setSchema(self.schema)
            .setInputCol("file_content")
            .setOutputCol("json"),
            JslDrugLeafletExtractor(),
            SlidingTextSplitter(
                inputCol="original_text",
                outputCols=["split_text", "text_segment_id", "start_index"],
            ),
            IdAppender(["id", "text_segment_id"], "id"),
            EmbedTextMaker(["split_text", "section"], "text"),
        ]

    @property
    def schema(self):
        _schema = StructType(
            [
                StructField("abuse", ArrayType(StringType())),
                StructField("active_ingredient", ArrayType(StringType())),
                StructField("adverse_reactions", ArrayType(StringType())),
                StructField("ask_doctor", ArrayType(StringType())),
                StructField("ask_doctor_or_pharmacist", ArrayType(StringType())),
                StructField("boxed_warning", ArrayType(StringType())),
                StructField("components", ArrayType(StringType())),
                StructField("contraindications", ArrayType(StringType())),
                StructField("controlled_substance", ArrayType(StringType())),
                StructField("dependence", ArrayType(StringType())),
                StructField("description", ArrayType(StringType())),
                StructField("disposal_and_waste_handling", ArrayType(StringType())),
                StructField("do_not_use", ArrayType(StringType())),
                StructField("dosage_and_administration", ArrayType(StringType())),
                StructField("dosage_forms_and_strengths", ArrayType(StringType())),
                StructField("drug_abuse_and_dependence", ArrayType(StringType())),
                StructField(
                    "drug_and_or_laboratory_test_interactions", ArrayType(StringType())
                ),
                StructField("drug_interactions", ArrayType(StringType())),
                StructField("general_precautions", ArrayType(StringType())),
                StructField("inactive_ingredient", ArrayType(StringType())),
                StructField("indications_and_usage", ArrayType(StringType())),
                StructField(
                    "information_for_owners_or_caregivers", ArrayType(StringType())
                ),
                StructField("information_for_patients", ArrayType(StringType())),
                StructField("instructions_for_use", ArrayType(StringType())),
                StructField("keep_out_of_reach_of_children", ArrayType(StringType())),
                StructField("nonteratogenic_effects", ArrayType(StringType())),
                StructField("nursing_mothers", ArrayType(StringType())),
                StructField("other_safety_information", ArrayType(StringType())),
                StructField("overdosage", ArrayType(StringType())),
                StructField("patient_medication_information", ArrayType(StringType())),
                StructField("pediatric_use", ArrayType(StringType())),
                StructField("precautions", ArrayType(StringType())),
                StructField("pregnancy", ArrayType(StringType())),
                StructField("pregnancy_or_breast_feeding", ArrayType(StringType())),
                StructField("references", ArrayType(StringType())),
                StructField("risks", ArrayType(StringType())),
                StructField("stop_use", ArrayType(StringType())),
                StructField("teratogenic_effects", ArrayType(StringType())),
                StructField("use_in_specific_populations", ArrayType(StringType())),
                StructField("user_safety_warnings", ArrayType(StringType())),
                StructField("veterinary_indications", ArrayType(StringType())),
                StructField("warnings", ArrayType(StringType())),
                StructField("warnings_and_cautions", ArrayType(StringType())),
                StructField("when_using", ArrayType(StringType())),
                StructField("purpose", ArrayType(StringType())),
                StructField("version", StringType()),
                StructField("effective_time", StringType()),
                StructField("set_id", StringType()),
                StructField("id", StringType()),
                StructField(
                    "openfda",
                    MapType(StringType(), ArrayType(StringType())),
                    nullable=True,
                ),
            ]
        )
        return StructType([StructField("results", ArrayType(_schema))])


class JslDrugLeafletSectionIngestor(JslBaseIngestor):
    @property
    def function_name(self):
        return "drugleaflets-section"

    @property
    def should_create_dataset_metadata(self):
        return False

    @property
    def ingestion_fields(self):
        return [
            "id",
            "field_name",
            "definition",
            "file_path",
            F.col("text").alias("embed_text"),
            F.col("embeddings.embeddings").getItem(0).alias("embedding"),
        ]

    @property
    def extractors(self) -> Iterable[Transformer]:
        return [
            JsonParser()
            .setSchema(self.schema)
            .setInputCol("file_content")
            .setOutputCol("json"),
            JslDrugLeafletSectionsExtractor(),
        ]

    @property
    def schema(self):
        return ArrayType(
            StructType(
                [
                    StructField("field_name", StringType()),
                    StructField("definition", StringType()),
                ]
            )
        )


class CustomKBArticlesIngestor(JslBaseIngestor):
    @property
    def function_name(self):
        return "medical_research"

    @property
    def ingestion_fields(self):
        fields = super().ingestion_fields
        fields.remove("text")
        return fields + [
            F.when(F.col("original_text").isNotNull(), F.col("original_text"))
            .otherwise(F.col("text"))
            .alias("text"),
            "title",
            "article_id",
            "alternative_article_ids",
            "keywords",
            "authors",
            "article_types",
            "date",
            "section_title",
            "journal_info",
        ]

    @property
    def extractors(self) -> Iterable[Transformer]:
        return [
            JsonParser()
            .setSchema(self.schema)
            .setInputCol("file_content")
            .setOutputCol("json"),
            CustomKBArticlesExtractor(),
        ]

    @property
    def schema(self):
        return ArrayType(
            StructType(
                [
                    StructField("text", StringType()),
                    StructField("original_text", StringType()),
                    StructField("article_id", StringType()),
                    StructField(
                        "alternative_article_ids",
                        ArrayType(
                            StructType(
                                [
                                    StructField("idtype", StringType()),
                                    StructField("value", StringType()),
                                ]
                            )
                        ),
                    ),
                    StructField("split_id", StringType()),
                    StructField("title", StringType()),
                    StructField("section_title", StringType()),
                    StructField("keywords", ArrayType(StringType())),
                    StructField("date", StringType()),
                    StructField(
                        "authors", ArrayType(MapType(StringType(), StringType()))
                    ),
                    StructField("article_types", ArrayType(StringType())),
                    StructField("journal_info", MapType(StringType(), StringType())),
                    StructField("meta", MapType(StringType(), StringType())),
                ]
            )
        )

class SpecialtyDocsIngestor(BaseIngestor):
    def __init__(
        self, read_path, file_type, save_path, settings, is_custom, index_last_update
    ):
        super().__init__(read_path, file_type, save_path, settings, is_custom, index_last_update)

        self.bucket_name = os.environ["jsl_data_bucket"]
        self.s3a_path = json.loads(os.environ["data_paths"])[0]
        self.read_path = read_path
        self.client = get_es_client()
        self.extract_folder = Path("clinical_guidelines/clinical_guidelines_specialties")
        self.valid_index_names = settings.specialty_index_names
        self.index_settings = get_mapping_for_clinical_guidelines_specialties()
        self.spark.sparkContext.setLogLevel("ERROR")

    def start(self):

        extract_folder_path = Path(self.extract_folder)
        if extract_folder_path.exists() and extract_folder_path.is_dir():
            for file in extract_folder_path.iterdir():
                if file.is_dir():
                    shutil.rmtree(file)  
                else:
                    file.unlink() 

        control_df = self.spark.createDataFrame([("control",)], ["col"])

        RecreateSpecialtyIndices(
            client=self.client,
            index_names=self.valid_index_names,
            index_settings=self.index_settings,
        ).transform(control_df)

        data_loader = get_data_loader(self.s3a_path, load_batch_size=1000)

        batch = next(data_loader.batches(), None)
        if batch:
            _, file_keys = batch
            for s3_uri in file_keys:
               
                _, _, s3_key = data_loader.parse_read_path(s3_uri)
                relative_path = s3_key[len(data_loader.prefix):].lstrip("/")
                local_path = Path(self.extract_folder) / relative_path
                local_path.parent.mkdir(parents=True, exist_ok=True)

                print(f"Downloading {s3_uri} to {local_path}")
                with open(local_path, "wb") as f:
                    f.write(data_loader.get_file(s3_uri).read())

            files_df = GetDownloadedFiles(self.extract_folder).transform(control_df)

            processed_rdd = files_df.rdd.map(lambda row: row["file_path"]).filter(lambda fp: fp) \
                .map(process_file).filter(lambda doc: doc)

            if processed_rdd.isEmpty():
                print("No valid documents to index.")
                return

            processed_rdd.foreachPartition(bulk_index_partition)

            CreateAvailableSpecialtiesIndex(self.client).transform(control_df)
        else:
            print("No files found in the S3 path.")
