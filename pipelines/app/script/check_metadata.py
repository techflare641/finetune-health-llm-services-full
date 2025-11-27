import json
import sys

from helpers.dataloader import S3DataLoader
from helpers.elastic_utils import *
from helpers.utils import config_boto3_credentials

config_boto3_credentials()

sample_size = 10000
indexes = [
    "dataset-e5-pubmed",
    "dataset-e5-medrxiv",
]

if len(sys.argv) > 1:
    if sys.argv[1] == "all":
        sample_size = 100000000
    else:
        sample_size = int(sys.argv[1])

if len(sys.argv) > 2:
    indexes = sys.argv[2].split(",")

es = get_es_client()

s3loader = S3DataLoader(read_path=f"s3a://{settings.snapshot_bucket}/PubMed")


def check_metadata(document):
    doc = document["_source"]
    try:
        if not doc.get("meta"):
            return False
        file_data = json.loads(
            s3loader.get_file(path=doc["file_path"]).read().decode("utf-8")
        )
        for key, value in doc.get("meta").items():
            s3_value = file_data["meta_info"].get(key)
            if isinstance(s3_value, list):
                check = True
                for a in value:
                    if a not in s3_value:
                        check = False
                        break
            else:
                check = s3_value != value

            if check:
                return {
                    "error": f"mismatch in file {doc['file_path']} for {key}",
                    "fail": True,
                    "reason": "mismatch",
                    "key": key,
                    "file_path": doc["file_path"],
                    "es_value": value,
                    "s3_value": s3_value,
                }
        return None
    except Exception as e:
        err = f"file { doc['file_path']} failed: { str(e)}"
        print(err)
        return {
            "error": err,
            "fail": True,
            "reason": "exception",
            "file_path": doc["file_path"],
        }


fails = []
fails_errors = []
total_count = 0


def check_docs(documents):
    global total_count, fails
    for i, doc in enumerate(documents):
        if i % 100 == 0:
            print(".", end="", flush=True)
        error = check_metadata(doc)
        if error:
            fails_errors.append(error)
            fails.append(doc["_source"]["file_path"])
    total_count += len(documents)


try:
    for index in indexes:
        print("Check index: ", index)
        query = {
            "query": {
                "function_score": {
                    "query": {"match_all": {}},
                    "random_score": {},  # This adds a random score to each document
                }
            }
        }

        try:
            scroll_result = es.search(
                index=index, body=query, size=min(10000, sample_size), scroll="10m"
            )
        except NotFoundError:
            print("Index not found: ", index)
            continue
        documents = scroll_result["hits"]["hits"]
        scroll_id = scroll_result["_scroll_id"]
        check_docs(documents)
        while True:
            scroll_results = es.scroll(scroll_id=scroll_id, scroll="30m")
            documents = scroll_result["hits"]["hits"]
            if not documents:
                break
            check_docs(documents)
            if total_count > sample_size:
                break
        print("\n")
finally:
    try:
        es.clear_scroll(scroll_id)
    except:
        pass
    print("Fails:", len(fails))
    json.dump(fails_errors, open("fails.json", "w"), indent=2)
    with open("fails.list", "w") as f:
        f.write("\n".join(fails))
    print("Finished.")
