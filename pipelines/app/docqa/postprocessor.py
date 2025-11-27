from os import path

from docqa.elastic_utils import get_documents_full_text_index, get_full_text_docs
from search.postproccesor import postprocess as search_postprocess


def postprocess(hits, kb, name_mapping):
    articles = hits["hits"]
    file_ids = [a["_id"].split("_")[0] for a in articles]
    full_text_docs = get_full_text_docs(
        get_documents_full_text_index(kb), file_ids=file_ids
    )
    full_texts = {
        doc["_id"]: doc["_source"] for doc in full_text_docs if "_source" in doc
    }
    for d in search_postprocess(hits):
        id = d["id"]
        d["kb"] = kb
        d["meta"]["doc_link"] = f"/docqa/file/{kb}/{id}"
        fid = id.split("_")[0]
        if fid in full_texts:
            d["meta"].update(full_texts[fid].get("meta", {}))
        file_id = path.splitext(d["meta"]["file_name"])[0]
        d["meta"]["file_id"] = file_id
        if file_id in name_mapping:
            d["meta"]["file_name"] = name_mapping[file_id]
        # Temporary disable OCR metadata
        d["meta"]["ocr_metadata"] = None
        yield d
