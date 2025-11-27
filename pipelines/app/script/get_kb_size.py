import sys

from ingestor.elastic_utils import *

client = get_es_client()

if len(sys.argv) < 2:
    raise ValueError("Please specify kb id.")
kb_id = sys.argv[1]

print("DOCS COUNT: ", count_docs_in_index(index_path=kb_id))
print("FILES COUNT: ", count_files_in_index(index_path=kb_id))
