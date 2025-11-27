from helpers.elastic_utils import get_es_client


def get_document_ids(index_name):
    es = get_es_client()
    document_ids = []
    page = 0
    scroll_timeout = "30m"  # Set a reasonable scroll timeout
    batch_size = 10000
    while True:
        # Use the scroll API for efficient pagination
        result = es.search(
            index=index_name,
            body={"query": {"match_all": {}}},
            size=batch_size,
            scroll=scroll_timeout,
            _source=["_id"],
        )

        # Extract document IDs from the search result
        hits = result["hits"]["hits"]
        if not hits:
            break

        document_ids.extend(hit["_id"] for hit in hits)
        page += 1

    return document_ids


def find_common_ids(index1_name, index2_name):
    # Get document IDs from both indices
    index1_document_ids = get_document_ids(index1_name)
    index2_document_ids = get_document_ids(index2_name)

    # Find common IDs
    common_ids = set(index1_document_ids) & set(index2_document_ids)

    return common_ids


if __name__ == "__main__":
    # Replace these with your actual index names
    client = get_es_client()
    indices = client.cat.indices(index="dataset-e5-pubmed-*", h="index").splitlines()

    for i in range(len(indices) - 1):
        for j in range(i + 1, len(indices)):
            print("Compare ", indices[i], "<>", indices[j], end=": ")
            common_ids = find_common_ids(indices[i], indices[j])
            if common_ids:
                print("Common IDs found:", common_ids)
            else:
                print("No common IDs found.")
