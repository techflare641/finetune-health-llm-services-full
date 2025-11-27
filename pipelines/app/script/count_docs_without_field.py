import sys

from helpers.elastic_utils import get_es_client

es = get_es_client()

if len(sys.argv) < 3:
    raise ValueError("Please specify kb id and field name.")

index_name = sys.argv[1]
specific_field = sys.argv[2]

query = {
    "bool": {
        "must_not": [
            {"exists": {"field": specific_field}},
        ]
    }
}

result = es.count(index=index_name, query=query)

search = es.search(
    index=index_name,
    query=query,
    size=100,
    source=[
        "_id",
        "meta.title",
        "meta.articleids",
        "species",
        "publication_type",
        "journal_ranking",
    ],
)
import json

json.dump(search["hits"]["hits"], open("missing.json", "w"))

document_count = result["count"]
print("COUNT:", document_count)
