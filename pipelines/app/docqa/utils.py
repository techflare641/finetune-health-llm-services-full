import json

from search.utils import AsyncElasticsearch, async_query_embedding, knn_search


def merge_ocr_metadata(*metas):
    coordinates = set()
    meta_dicts = []
    for meta in metas:
        if not meta:
            continue
        if not isinstance(meta, dict):
            meta = json.loads(meta)
        if not meta:
            continue
        meta_dicts.append(meta)
        coordinates = coordinates | set(
            tuple(item.items()) for item in meta.get("coordinates", [])
        )
    res = meta_dicts[0]
    res["coordinates"] = sorted(
        (dict(item) for item in coordinates), key=lambda k: k["char"]
    )
    return json.dumps(res)


def merge_overlap(string1, string2):
    overlap = 0
    for i in range(1, min(len(string1), len(string2))):
        if string1.endswith(string2[:i]):
            overlap = i
    merged_string = string1 + string2[overlap:]
    return merged_string


async def get_gap_docs(client: AsyncElasticsearch, index, file_path, start, end):
    res = await client.search(
        index=index,
        query={
            "bool": {
                "must": [
                    {"match": {"file_path": file_path}},
                    {"range": {"start_doc_index": {"gt": start, "lt": end}}},
                ]
            }
        },
        timeout="60s",
    )
    if "hits" not in res:
        return []
    return res["hits"]["hits"]


async def auto_merge_search(
    client: AsyncElasticsearch,
    indexes,
    vector,
    k=5,
    knn_candidates=10,
    include_meta=True,
    threshold=0.5,
    from_date=None,
    to_date=None,
    merge_distance=2048,
):
    docs = await knn_search(
        client=client,
        indexes=indexes,
        vector=vector,
        k=k,
        knn_candidates=knn_candidates,
        include_meta=include_meta,
        threshold=threshold,
        from_date=from_date,
        to_date=to_date,
    )
    sorted_docs = sorted(
        docs, key=lambda d: (d["_source"]["file_path"], d["_source"]["start_doc_index"])
    )
    if len(sorted_docs) == 0:
        return []
    merged_docs = [sorted_docs[0]]
    for doc in sorted_docs[1:]:
        prev_source = merged_docs[-1]["_source"]
        source = doc["_source"]
        prev_offset = prev_source["start_doc_index"]
        offset = source["start_doc_index"]
        if (
            source["file_path"] == prev_source["file_path"]
            and (offset - prev_offset) < merge_distance
        ):
            gap_docs = await get_gap_docs(
                client=client,
                index=doc["_index"],
                file_path=source["file_path"],
                start=prev_offset,
                end=offset,
            )
            text = prev_source["text"]
            ocr_metas = [prev_source["meta"].get("ocr_metadata")]
            for gap_doc in gap_docs:
                text = merge_overlap(text, gap_doc["_source"]["text"])
                ocr_metas.append(gap_doc["_source"]["meta"].get("ocr_metadata"))
            text = merge_overlap(text, source["text"])
            ocr_metas.append(source["meta"].get("ocr_metadata"))
            if ocr_metas[0]:
                 merged_docs[-1]["_source"]["meta"]["ocr_metadata"] = ocr_metas[0]
            merged_docs[-1]["_source"]["text"] = text
            merged_docs[-1]["_source"]["start_doc_index"] = source["start_doc_index"]
            merged_docs[-1]["_score"] = (merged_docs[-1]["_score"] + doc["_score"]) / 2
        else:
            merged_docs.append(doc)
    res = sorted(merged_docs, key=lambda d: d["_score"], reverse=True)
    return res
