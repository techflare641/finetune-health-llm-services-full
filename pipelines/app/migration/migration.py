import sys

from helpers.utils import config_boto3_credentials
from ingestor.elastic_utils import (
    create_dataset_template,
    get_es_client,
    scale_index_shards_if_neccesary,
)


def migrate_datasets_mappings():
    client = get_es_client()
    indices = client.cat.indices(index="dataset-*", h="index").splitlines()
    dones = []
    for index in indices:
        print(f"Updating dataset mapping {index}", flush=True)
        parts = index.split("-")
        orignal_name = "-".join(parts[:-1])
        if orignal_name in dones:
            continue
        dones.append(orignal_name)
        scale_index_shards_if_neccesary(orignal_name, force=True)


def migrate_templates():
    print("Updating templates", flush=True)
    client = get_es_client()
    results = client.search(index="available-datasets", filter_path="hits.hits")
    for r in results["hits"]["hits"]:
        template_name = r["_id"] + "-template"
        client.indices.delete_index_template(name=template_name, ignore=[400, 404])
        new_id = r["_id"]
        create_dataset_template(
            new_id, is_jsl_article=r["_source"].get("created_by") == "API"
        )
    client.indices.delete_template(name="datasets-template", ignore=[400, 404])


def migrate_add_function_field():
    print("Updating function_field", flush=True)
    client = get_es_client()
    results = client.search(index="available-datasets", filter_path="hits.hits")
    maping = {
        "pubmed": "medical_research",
        "medrxiv": "medical_research",
        "biorxiv": "medical_research",
        "cignainsuranceplans": "cigna_policies",
        "drugleaflet": "drug_leaflet_search",
        "clinicalencounters": "medical_research",
        "clinicalguidelines": "medical_research",
    }
    for r in results["hits"]["hits"]:
        for name, function_name in maping.items():
            if f"-{name}" in r["_id"]:
                res = client.update(
                    index="available-datasets",
                    id=r["_id"],
                    doc={"function": function_name},
                )
                print("RES:", res)
    print("Function fields added.", flush=True)


def migrate():
    config_boto3_credentials()
    if len(sys.argv) < 2:
        print("No migration selected.")

    for op in sys.argv[1:]:
        migration_name = f"migrate_{op}"
        migration_to_call = globals().get(migration_name)
        if not migration_to_call:
            raise ValueError(f"migration function {migration_name} not found.")
        migration_to_call()
    print("Migration Completed.")


if __name__ == "__main__":
    migrate()
