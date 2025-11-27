import sys

from helpers.elastic_utils import get_es_client

es = get_es_client()

if len(sys.argv) < 3:
    raise ValueError("Please specify kb id and field name.")
ids = set()
for id in sys.argv[1:]:
    for i in id.split(","):
        if i:
            ids.add(i)


query = {"terms": {"_id": list(ids)}}

result = es.search(query=query, index="dataset-e5-pubmed")

hits = result["hits"]["hits"]

res = []
for hit in hits:
    res.append(
        {
            "title": hit["_source"]["meta"]["title"],
            "journal_name": hit["_source"]["meta"]["fulljournalname"],
            "publication_type": hit["_source"].get("publication_type"),
        }
    )
print("RESULT:", res)
print("COUNT:", len(res))
