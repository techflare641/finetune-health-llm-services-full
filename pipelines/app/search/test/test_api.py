import os
import sys
from unittest.mock import AsyncMock, MagicMock, patch

with patch("apscheduler.schedulers.asyncio.AsyncIOScheduler.start", lambda self: None):
    # lambda: None -> simple way of making function do nothing
    with patch("helpers.elastic_utils.create_metadata_index", lambda: None):
        from search.api import (
            app,
            secure_router,
            check_api_key,
            ValidationException
        )

import pytest
from elasticsearch import NotFoundError
from fastapi import FastAPI, APIRouter
from fastapi.testclient import TestClient
from fastapi.responses import JSONResponse
import json
import re
from io import BytesIO
from urllib.parse import quote
import mimetypes

app.include_router(secure_router)
client = TestClient(app)
app.dependency_overrides[check_api_key] = lambda: True

TEST_ID = "test_id123"


@pytest.fixture
def kb_sample_input():
    return {
        "path": "s3a://test_bucket/test_path",
        "name": "Test kb",
        "types": ["pdf", "doc"],
        "description": "unit test KB sample",
        "function": "test_function"
    }


@pytest.mark.asyncio
async def test_root():

    res = client.get("/")

    assert res.status_code == 200
    assert res.json() == {"message": "Welcome to Search APP! The endpoints here are meant to be used internally."}


@patch("search.api.async_get_kbs_info", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_get_kbs(mock_get_kbs_info):

    # test for successful case
    kb1 = {
        "id": "kb1",
        "embedding": "bge_small_en_v1_5",
        "total_docs": 3,
        "total_files": 2,
        "last_update": "2024-02-02",
        "name": "Knowledge base test1",
        "is_custom": True,
        "status": "active",
        "description": "testing 1",
        "function": None,
        "endpoint": None,
        "display_type": "dialog"
    }

    # test for different embedding
    kb3 = {
        "id": "kb3",
        "embedding": "somethingelse",
        "total_doc": 1,
        "total_file": 1,
        "status": "active",
        "display_type": "dialog"
    }

    mock_get_kbs_info.return_value = [kb1, kb3]


    params = {"args": "{}", "kwargs": "{}"}
    res = client.get("/kb", params=params)

    expected_output = kb1
    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")
    assert res.status_code == 200
    assert res.json() == {"kbs": [expected_output]}


@patch("search.api.async_get_kbs_info", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_get_functions(mock_get_kbs_info):

    test_input1 = {
        "function": "test_function1"
    }

    test_input2 = {
        "function": None
    }

    mock_get_kbs_info.return_value = [test_input1, test_input2]

    # does not have default parameter value
    params = {"args": "{}", "kwargs": "{}"}
    res = client.get("/functions", params=params)

    expected_output = [{"function": test_input1['function'],
                        "endpoint": f"/call/{test_input1['function']}"
                        }]
      
    print(f"API sorted response JSON: {json.dumps(res.json(), indent=4)}")
    print(expected_output)

    assert res.status_code == 200
    assert res.json() == {"functions": expected_output}


@patch("search.api.async_scan_s3_bucket", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_preview_kb(mock_scan_s3_bucket, kb_sample_input):

    # helper function
    def side_effect(read_path, file_type, load_batch_size, credentials, timeout):
        if file_type == "pdf":
            return (None, ["file1.pdf", "file2.pdf"])
        elif file_type == "doc":
            return (None, ["file1.doc", "file2.doc", "file3.doc"])
        else:
            return (None, [])

    mock_scan_s3_bucket.side_effect = side_effect

    # json_input = json.dumps(kb_sample_input)

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", "/kb/preview", json=kb_sample_input, params=params)

    expected_output = {
        "files": ["file1.pdf", "file2.pdf", "file1.doc", "file2.doc", "file3.doc"],
        "total": 5,
        "types": {"pdf": 2, "doc": 3}
    }

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200
    assert res.json() == expected_output


@patch("search.api.async_get_kbs_info", new_callable=AsyncMock)
@patch("search.api.es_client.update", new_callable=AsyncMock)
@patch("search.api.es_client.get", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_update_kb(mock_client_get, mock_client_update, mock_get_kbs_info, kb_sample_input):

    mock_client_get.return_value = {"_source": {"created_by": "API"}}
    mock_client_update.return_value = None
    mock_get_kbs_info.return_value = None

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", f"/kb/{TEST_ID}", json=kb_sample_input, params=params)

    expected_output = {"message": f"{TEST_ID} updated successfully.",
                       "id": TEST_ID
                       }

    assert res.status_code == 200
    assert res.json() == expected_output


@patch("search.api.es_client.get", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_update_kb_notfound(mock_client_get, kb_sample_input):

    mock_client_get.side_effect = NotFoundError(404, "not found", {}, {})

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", f"/kb/{TEST_ID}", json=kb_sample_input, params=params)

    print(f"API response: {json.dumps(res.json(), indent=4)}")

    assert res.status_code != 200
    err_msg = res.json().get("error").get("message").lower()
    assert f"knowledge base not found" in err_msg


@patch("search.api.es_client.get", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_update_kb_cannot_update(mock_client_get, kb_sample_input):

    mock_client_get.return_value = {"_source": {"created_by": "not_API"}}
    
    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", f"/kb/{TEST_ID}", json=kb_sample_input, params=params)

    print(f"API response: {json.dumps(res.json(), indent=4)}")
    assert res.status_code != 200
    err_msg = res.json().get("error").get("message").lower()
    assert f"knowledge base is created by ingestor application and cannot be updated." in err_msg


@patch("search.api.async_get_kbs_info", new_callable=AsyncMock)
@patch("search.api.es_client.create", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_create_kb(mock_client_create, mock_get_kbs_info, kb_sample_input):

    mock_client_create.return_value = None
    mock_get_kbs_info.return_value = None

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", "/kb", params=params, json=kb_sample_input)

    # from helpers.setting
    dataset_index_prefix = "dataset"
    embedding = "bgs"

    kb_name = re.sub(r'[_\.\s/*?<>|:"\\-]', "-", kb_sample_input["name"]).lower()

    expected_id = f"{dataset_index_prefix}-{embedding}-{kb_name}"

    expected_output = {"message": f"{expected_id} created successfully.",
                       "id": f"{expected_id}"
                       }

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")
    print(f"Expected_output: {expected_output}")
    
    assert res.status_code == 200
    assert res.json() == expected_output


@patch("search.api.async_get_kbs_info", new_callable=AsyncMock)
@patch("search.api.es_client.delete", new_callable=AsyncMock)
@patch("search.api.es_client.indices.delete", new_callable=AsyncMock)
@patch("search.api.es_client.cat.indices", new_callable=AsyncMock)
@patch("search.api.es_client.get", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_delete_kb(mock_client_get, mock_client_catIndices,
                         mock_indices_delete, mock_client_delete, mock_get_kbs_info):
    
    mock_client_get.return_value = {"_source": {"created_by": "API"}}
    mock_client_catIndices.return_value = f"{TEST_ID}"
    mock_indices_delete.return_value = None
    mock_client_delete.return_value = None
    mock_get_kbs_info.return_value = None

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("DELETE", f"/kb/{TEST_ID}", params=params)

    expected_output = {"message": f"{TEST_ID} deleted successfully."}

    assert res.status_code == 200
    assert res.json() == expected_output


@patch("search.api.async_query_embedding", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_embed_texts(mock_query_embedding):

    sample_embedding = [0.1, 0.2, 0.3, 0.4]
    mock_query_embedding.return_value = sample_embedding

    sample_input = {"texts": ["test embedding", "for testing"]}

    params={"args": "{}", "kwargs": "{}"}
    res = client.request("POST", "/embed_texts", json=sample_input, params=params)

    expected_output = {"embeddings": sample_embedding}

    print(f"API res JSON: {json.dumps(res.json(), indent=4)}")
    assert res.status_code == 200
    assert res.json() == expected_output


@patch("search.api.es_client.mget", new_callable=AsyncMock)
@patch("search.api.get_splits", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_splits_document(mock_get_splits, mock_client):

    mock_client.return_value = {
        "docs": [
            {"found": True, "_id": "test_kb1"},
            {"found": True, "_id": "test_kb2"}
        ]
    }

    sample_input = {
        "kbs": ["test_kb1", "test_kb2"],
        "ids": ["test_id1", "test_id2"]
    }

    mock_get_splits.return_value = ["artilces1", "articles2"]

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("GET", "/splits", json=sample_input, params=params)

    print(f"API RESPONSE: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200


@patch("search.api.es_client.mget", new_callable=AsyncMock)
@patch("search.api.query_articles", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_query_documents(mock_query_articles, mock_client):

    mock_client.return_value = {
        "docs": [
            {"found": True, "_id": "KB1"},
            {"found": True, "_id": "KB2"}
        ]
    }

    sample_input = {"kbs": ["KB1", "KB2"], "ids": ["id1", "id2"]}

    test_articles = ["article1", "article2"]
    test_times = {"times": 0.123}

    mock_query_articles.return_value = (test_articles, test_times)

    params={"args": "{}", "kwargs": "{}"}
    res = client.request("POST", "/query", json=sample_input, params=params)
    
    print(f"API res JSON: {json.dumps(res.json(), indent=4)}")

    res_data = res.json()

    assert res.status_code == 200
    assert res_data["results"] == test_articles
    assert res_data["kbs"] == sample_input["kbs"]

    # checking for time and total time >= 0
    assert "times" in res_data
    times = res_data["times"]
    assert isinstance(times, dict)
    assert times.get("times") == test_times["times"]
    assert "total" in times
    assert isinstance(times["total"], float)
    assert times["total"] >= 0


@patch("search.api.async_get_kbs_info", new_callable=AsyncMock)
@patch("search.api.query_drug_leaflets", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_call_lookup(mock_drug_leaflets, mock_get_kbs_info):

    kb1 = {
        "id": "KB1",
        "function": "drugleaflets",
        "embedding": "bge_small_en_v1_5"
    }

    kb2 = {
        "id": "KB2",
        "function": "drugleaflets",
        "embedding": "bge_small_en_v1_5"
    }

    mock_get_kbs_info.return_value = [kb1, kb2]

    test_articles = ["article1", "article2"]
    test_dedup_info = {"info": "some info"}
    mock_drug_leaflets.return_value = (test_articles, test_dedup_info)

    sample_input = {
        "kbs": ["KB1"],
        "drugs": ["some drugs"],
        "sections": ["section1"],
        "query": "test query"
    }

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", "/call/drugleaflets", json = sample_input, params=params)
    
    expected_output = {
        "results": test_articles,
        "deduplicate_debug_info": test_dedup_info ,
        "kbs": ["KB1"],
        "items": len(test_articles)
    }

    assert res.status_code == 200
    assert res.json() == expected_output


@patch("search.api.async_get_s3_file", new_callable=AsyncMock)
@patch("search.api.es_client.get", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_get_drugleaflets_doc(mock_client_get, mock_get_s3file):
    test_index = "TEST_IDX"
    split_id = "test_id"

    test_file_path = "/test/path.pdf"
    paragraph = {"file_path": test_file_path}
    mock_client_get.return_value = {"_source": paragraph}

    file_content = b"testing file content"
    mock_get_s3file.return_value = BytesIO(file_content)

    expected_filename = os.path.basename(test_file_path)
    expected_header = f'attachment; filename="{expected_filename}"'

    expected_media_type, _ = mimetypes.guess_type(expected_filename)
    if not expected_media_type:
        expected_media_type = "text/plain"

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("GET", f"/drugleaflets/{test_index}/{split_id}", params=params)

    assert res.status_code == 200
    assert res.headers.get("Content-Disposition") == expected_header
    assert res.headers.get("Content-type") == expected_media_type
    assert res.content == file_content


@patch("search.api.async_get_kbs_info", new_callable=AsyncMock)
@patch("search.api.query_articles", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_call_function(mock_query_articles, mock_get_kbs_info):

    function_name = "test_function"

    kb1 = {
        "id": "KB1",
        "function": "test_function",
        "embedding": "test_embedding"
    }

    kb2 = {
        "id": "KB2",
        "function": "test_function",
        "embedding": "test_embedding"
    }

    mock_get_kbs_info.return_value = [kb1, kb2]

    test_articles = ["article1", "artcile2"]
    test_qtimes = {"query_time": 0.1}

    mock_query_articles.return_value = (test_articles, test_qtimes)

    sample_input = {
        "kbs": ["KB1"],
        "query": "test query"
    }

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", f"/call/{function_name}", json=sample_input, params=params)

    data = res.json()

    expected_output = {
        "results": test_articles,
        "kbs": sample_input["kbs"]
    }

    assert res.status_code == 200
    assert data["results"] == expected_output["results"]
    assert data["kbs"] == expected_output["kbs"]
    assert "times" in data
    for key in ("filter_kbs_by_function", "query", "total"):
        assert key in data["times"]


@patch("search.api.get_document_by_id", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_get_doc_file(mock_get_doc_by_id):

    kb = "KB1"
    id = "test_id"
    test_filename = "test_file.txt"

    doc_content = b"Testing document"
    test_doc = BytesIO(doc_content)

    mock_get_doc_by_id.return_value = (test_filename, test_doc)

    expected_header = f'attachment; filename="{quote(test_filename)}"'
    test_media_type, _ = mimetypes.guess_type(test_filename)
    if not test_media_type:
        test_media_type = "text/plain"
    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("GET", f"/doc/{kb}/{id}", params=params)

    print(res.content)

    assert res.status_code == 200
    assert res.headers.get("Content-Disposition") == expected_header
    assert res.headers.get("Content-type").startswith("text/plain")
    assert res.content == doc_content


@patch("search.api.async_get_articles_type", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_get_articles_type(mock_get_articles_type):

    test_type_response = ["article_type1", "article_type2"]
    test_kbs_response = ["KB1", "KB3"]

    mock_get_articles_type.return_value = (test_type_response, test_kbs_response)

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("GET", "/publication_types", params=params)

    print(f"API response: {json.dumps(res.json(), indent=4)}")
    expected_output = {
        "results": ["article_type1", "article_type2"],
        "kbs": ["KB1", "KB3"]
    }

    assert res.status_code == 200
    assert res.json() == expected_output
    

@patch("search.api.clear_cache", new_callable=MagicMock)
@pytest.mark.asyncio
async def test_delete_get_function(mock_clear_cache):

    mock_clear_cache.return_value = None

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("DELETE", "/clear_cache", params=params)

    assert res.status_code == 200
    assert res.json() == {"ok": True}

