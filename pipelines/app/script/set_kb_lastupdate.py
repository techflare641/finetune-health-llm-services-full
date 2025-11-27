import sys

from ingestor.elastic_utils import *

client = get_es_client()

if len(sys.argv) < 3:
    raise ValueError(
        "Please specify kb id and timestamp. like python set_lb_lastupdate.py dataset-sample 1700000000."
    )
kb_id = sys.argv[1]
timestamp = int(sys.argv[2])

res = client.update(
    index=settings.metadata_index_name,
    id=kb_id,
    body={
        "doc": {
            "last_update": timestamp,
            "status": "COMPLETED",
            "total_files": count_files_in_index(index_path=kb_id),
        }
    },
)

print("RESULT: ", res)
