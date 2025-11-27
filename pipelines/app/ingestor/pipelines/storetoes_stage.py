from itertools import tee

from elasticsearch import helpers
from helpers.logs import logger
from ingestor.elastic_utils import (
    create_dataset_index,
    create_dataset_template,
    get_es_client,
)
from ingestor.pipelines.base.stage import BaseStage


class StoreToEsStage(BaseStage):
    def __init__(self, index_name, is_full_text=False):
        self.index_name = index_name
        self.is_full_text = is_full_text
        self.elastic_search = None

    def load(self):
        self.elastic_search = get_es_client()

    def get_full_text_index(self, index_name: str):
        return f"{index_name}-full-text"

    def bulk_write_to_es(self, index_name, data):
        """Bulk write data to Elasticsearch."""
        actions = [
            {
                "_op_type": "index",
                "_index": index_name,
                "_id": item["id"].split("_")[0] if self.is_full_text else item["id"],
                "_source": {
                    **item,
                    "document": None
                }
            }
            for item in data
        ]

        success, response = helpers.bulk(
            self.elastic_search, actions, stats_only=False, raise_on_error=False
        )
        for item in response:
            action = list(item.keys())[0]  # This will be 'index', 'update', etc.
            if (
                "error" in item[action]
            ):  # Check if there's an error in the response for this document
                doc_id = item[action].get("_id", "unknown")
                error = item[action]["error"]
                logger.error(f"Document ID {doc_id} failed: {error}")
        if not success:
            raise Exception("Write to ES failed.")

    def process(self, data):
        orig, data = tee(data)
        index_name = (
            self.get_full_text_index(self.index_name)
            if self.is_full_text
            else self.index_name
        )
        for batch in self.batch_iterable(data, batch_size=1024):
            self.bulk_write_to_es(index_name, batch)
        return orig
