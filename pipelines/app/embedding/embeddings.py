import asyncio
from abc import abstractmethod
from typing import Iterable, Union

from celery.exceptions import TimeoutError
from helpers.logs import logger
from helpers.settings import settings
from pyspark.ml import Transformer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sparknlp.annotator import *
from sparknlp.base import *

from .celery_config import app


class BaseEmbedding:
    name: str
    dims: str

    def __init__(self, spark=None):
        self._spark = spark
        self._pipeline = None
        self._light_pipeline = None

    @abstractmethod
    def model(self):
        pass

    @property
    def spark(self) -> SparkSession:
        return self._spark

    @property
    def index_prefix(self):
        return self.name

    @property
    def column_format(self):
        return F.col("embeddings.embeddings").getItem(0).alias("embedding")

    @property
    def embedding_stages(self):
        return [
            DocumentAssembler().setInputCol("text").setOutputCol("document"),
            self.model()
            .setInputCols(["document"])
            .setOutputCol("embeddings")
            .setBatchSize(settings.embedding_batch_size),
        ]

    def pipeline(self, extractors: Iterable[Transformer] = [], skip_embedding=False):
        if not self._pipeline:
            empty_df = self.spark.createDataFrame([[""]], ["text"])
            if skip_embedding:
                embedding_stages = []
            else:
                embedding_stages = self.embedding_stages
            self._pipeline = Pipeline(
                stages=[
                    *extractors,
                    *embedding_stages,
                ]
            ).fit(empty_df)
        return self._pipeline

    def transform(self, df, extractors=[], skip_embedding=False):
        return self.pipeline(
            extractors=extractors, skip_embedding=skip_embedding
        ).transform(df)

    @property
    def light_pipeline(self):
        if not self._light_pipeline:
            self._light_pipeline = LightPipeline(self.pipeline(), parse_embeddings=True)
        return self._light_pipeline

    def query(self, query: Union[str, Iterable[str]]):
        is_single = False
        if isinstance(query, str):
            is_single = True
            query = [query]
        result = self.light_pipeline.annotate(query)
        embedding = [list(map(float, r["embeddings"][0].split())) for r in result]
        return embedding[0] if is_single else embedding

    @property
    def task_id(self):
        return f"embeddings.{self.name}"

    def call_task(self, *args, **kwargs):
        return app.send_task(self.task_id, args=args, kwargs=kwargs)

    def format_result(self, embeds, is_single=False):
        if is_single:
            return embeds[0]
        return embeds

    def embed(self, input_texts, is_single=False):
        result = self.call_task(input_texts)
        embeds = result.get(timeout=10)
        return self.format_result(embeds, is_single=is_single)

    async def async_embed(self, input_texts, is_single=False, timeout=10):
        result = self.call_task(input_texts)
        try:
            embeds = result.get(timeout=0.25)
        except TimeoutError:
            logger.debug("waiting for embedding...")
            embeds = None
        if not embeds:
            i = 5
            delay = 0.25
            while not result.ready() and i * delay < timeout:
                await asyncio.sleep(delay)
                i += 1
            embeds = result.get(timeout=1)
        return self.format_result(embeds, is_single=is_single)


class E5Embeding(BaseEmbedding):
    name: str = "e5"
    dims: int = 768

    def model(self):
        return E5Embeddings.pretrained(
            name="e5_base_v2", lang="en"
        ).setMaxSentenceLength(510)


class DebertaEmbeding(BaseEmbedding):
    name: str = "deberta"
    dims: int = 768

    def model(self):
        return DeBertaEmbeddings.pretrained("deberta_v3_small", "en")


class BgeSmallV1_5(BaseEmbedding):
    name: str = "bge_small_en_v1_5"
    dims: int = 384

    @property
    def index_prefix(self):
        return "bgs"

    def model(self):
        model = BGEEmbeddings.pretrained("bge_small_en_v1.5")
        return model


def get_embedding_instance(
    spark: SparkSession = None, embedding: str = None
) -> BaseEmbedding:
    logger.debug(f"Load embedding. embedding={embedding}")
    if not embedding:
        embedding = settings.embedding
    if embedding == "e5":
        return E5Embeding(spark)
    if embedding == "deberta":
        return DebertaEmbeding(spark)
    if embedding == "bge_small_en_v1_5":
        return BgeSmallV1_5(spark)
    raise ValueError(f"Unknown Embedding: {embedding}")


def get_embedding_dims(embedding: str):
    if embedding == "e5":
        return E5Embeding.dims
    if embedding == "deberta":
        return DebertaEmbeding.dims
    if embedding == "bge_small_en_v1_5":
        return BgeSmallV1_5.dims
    raise ValueError(f"Unknown Embedding: {embedding}")
