import json
import os
from datetime import datetime, timezone
from pathlib import Path
import hashlib
from elasticsearch import helpers
from helpers.elastic_utils import get_es_client

def get_downloaded_files(extract_folder):
    """Get all the JSON files"""
    json_files = []
    for root, _, files in os.walk(extract_folder):
        for file in files:
            if (
                file.endswith(".json")
                and not root.startswith(str(extract_folder / "__MACOSX"))
                and not file.startswith("._")
            ):
                json_files.append(os.path.join(root, file))
    return json_files

def remove_empty_keys(data):
    """Removes empty keys from JSON data."""
    if isinstance(data, dict):
        return {
            k: remove_empty_keys(v)
            for k, v in data.items()
            if v not in [None, "", [], {}]
        }
    elif isinstance(data, list):
        return [remove_empty_keys(v) for v in data if v not in [None, "", [], {}]]
    return data

def normalize_content(data, index_name):
    """Normalize the content of the JSON data"""
    if isinstance(data, dict):
        doc_id = data.get("metadata", {}).get("id")
        for i, section in enumerate(data.get("sections", []), start=1):
            section["section_id"] = f"{index_name}-{doc_id}-section-{i}"

            for subsection in section.get("subsections", []):
                table = subsection.get("table", {})
                if "content" in table:
                    if isinstance(table["content"], (dict, list)):
                        table["content"] = json.dumps(table["content"], ensure_ascii=False)
                    elif not isinstance(table["content"], str):
                        table["content"] = str(table["content"])

                list_data = subsection.get("list", {})
                if "items" in list_data:
                    if isinstance(list_data["items"], (dict, list)):
                        list_data["items"] = json.dumps(list_data["items"], ensure_ascii=False)
                    elif not isinstance(list_data["items"], str):
                        list_data["items"] = str(list_data["items"])

    return data

def process_file(file_path):
    """Process the file"""

    try:
        index_name = Path(file_path).parts[-2]
        with open(file_path, "r", encoding="utf-8") as f:
            content = json.load(f)
        content = remove_empty_keys(content)
        content = normalize_content(content, index_name)
        content = preprocess_json(content)

        doc_id = hashlib.md5(file_path.encode("utf-8")).hexdigest()
        return {
            "file_path": file_path,
            "index_name": index_name,
            "_id": doc_id,
            "doc": content,
        }
    except Exception as e:
        print(f"Error processing {file_path}: {e}")
        return None


def preprocess_json(data):
    """Preprocess the JSON data"""

    def normalize_table_content(table):
        if "content" in table:
            while not isinstance(table["content"], str):
                if isinstance(table["content"], dict):
                    headers = table["content"].get("headers", [])
                    rows = table["content"].get("rows", [])
                    formatted_rows = [
                        (
                            " | ".join(f"{key}: {value}" for key, value in row.items())
                            if isinstance(row, dict)
                            else str(row)
                        )
                        for row in rows
                    ]
                    table["content"] = "\n".join([" | ".join(headers)] + formatted_rows)
                elif isinstance(table["content"], list):
                    table["content"] = " | ".join(map(str, table["content"]))
                else:
                    table["content"] = str(table["content"])

    def normalize_text_field(subsection):
        if "text" in subsection:
            if isinstance(subsection["text"], dict) and "values" in subsection["text"]:
                subsection["text"] = "\n".join(map(str, subsection["text"]["values"]))
            elif isinstance(subsection["text"], list):
                subsection["text"] = "\n".join(map(str, subsection["text"]))
            else:
                subsection["text"] = str(subsection["text"])

    if isinstance(data, dict):
        for section in data.get("sections", []):
            if "table" in section and isinstance(section["table"], dict):
                normalize_table_content(section["table"])
            for subsection in section.get("subsections", []):
                normalize_text_field(subsection)
                if "table" in subsection and isinstance(subsection["table"], dict):
                    normalize_table_content(subsection["table"])
    return data


def bulk_index_partition(rows):
    """Bulk index the documents"""
    client = get_es_client()
    index_groups = {}

    for row in rows:
        index = row["index_name"]
        index_groups.setdefault(index, []).append(row)

    for index_name, docs in index_groups.items():
        actions = [
            {"_index": index_name, "_id": doc["_id"], "_source": doc["doc"]}
            for doc in docs
        ]
        helpers.bulk(client, actions)
        for doc in docs:
            title = doc["doc"].get("title", "Untitled")
            print(f"Indexed document '{title}' (ID: {doc['_id']}) into '{index_name}'")


def delete_existing_index(client, index_name="available-specialties"):
    """Delete the existing indexes"""
    try:
        if client.indices.exists(index=index_name):
            client.indices.delete(index=index_name)
            print(f"Previous '{index_name}' index deleted.")
    except Exception as e:
        print(f"Error deleting previous '{index_name}' index: {e}")


def get_specialty_indexes(client):
    """Get the specialty indexes"""
    return client.indices.get_alias(index="specialty*")


def get_index_metadata(client, index):
    """Get the index metadata for all specialty indexes"""
    try:
        index_settings = client.indices.get_settings(index=index)
        index_stats = client.indices.stats(index=index)

        creation_date_epoch = int(
            index_settings[index]["settings"]["index"]["creation_date"]
        )
        creation_date = datetime.fromtimestamp(creation_date_epoch / 1000, timezone.utc)
        status = index_stats["indices"][index]["status"]

        return {
            "index_name": index,
            "creation_date": creation_date.strftime("%Y-%m-%d %H:%M:%S"),
            "status": status,
            "last_updated": get_last_updated(client, index),
        }
    except Exception as e:
        print(f"Error fetching metadata for index {index}: {e}")
        return {
            "index_name": index,
            "creation_date": "Unknown",
            "status": "Unknown",
            "last_updated": "Error fetching data",
        }


def get_last_updated(client, index):
    """Fetch when an index was last updated"""
    batch_size = 1000
    query = {"_source": ["last_updated"], "size": batch_size}

    last_doc = 0
    latest_timestamp = None

    while True:

        query["from"] = last_doc
        response = client.search(index=index, body=query)

        if not response["hits"]["hits"]:
            break

        timestamps = [
            hit["_source"].get("last_updated") for hit in response["hits"]["hits"]
        ]
        batch_latest_timestamp = max(
            timestamps, key=lambda x: datetime.fromisoformat(x.replace("Z", "+00:00"))
        )

        if latest_timestamp is None or datetime.fromisoformat(
            batch_latest_timestamp.replace("Z", "+00:00")
        ) > datetime.fromisoformat(latest_timestamp.replace("Z", "+00:00")):
            latest_timestamp = batch_latest_timestamp
        last_doc += batch_size

    if latest_timestamp:
        print(f"Latest last_updated: {latest_timestamp}")
        return latest_timestamp
    else:
        print("No documents found.")
        return None


def index_available_specialties(client, available_specialties):
    """Index the available specialties"""
    try:
        for doc in available_specialties:
            client.index(index="available-specialties", body=doc)
        print("Data successfully indexed into 'available-specialties'.")
    except Exception as e:
        print(f"Error indexing data into 'available-specialties': {e}")


def recreate_indices(client, index_names, index_settings):
    for index_name in index_names:
        if client.indices.exists(index=index_name):
            print(f"Deleting existing index: {index_name}")
            client.indices.delete(index=index_name)
        print(f"Creating index: {index_name}")
        client.indices.create(index=index_name, body=index_settings)