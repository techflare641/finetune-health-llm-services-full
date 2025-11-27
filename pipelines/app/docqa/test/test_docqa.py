from fastapi import FastAPI, APIRouter
from fastapi.testclient import TestClient
from fastapi.responses import JSONResponse, FileResponse, Response
import os
import sys

curr_path   = os.path.dirname(os.path.abspath(__file__))
parent_dir  = os.path.abspath(os.path.join(curr_path, os.pardir, os.pardir))
sys.path.insert(0, parent_dir)

import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from elasticsearch.exceptions import ConflictError, NotFoundError
import json
from docqa.docqa import (
    secure_router,
    get_current_user, 
    settings,
    DeleteFilesRequest, 
    delete_files,
    get_doc_file
)
from search.validators import ValidationException
from uuid import uuid4
from docqa.docqa import DocQAQueryRequest
from docqa.models import Message

app = FastAPI()
app.include_router(secure_router)
app.dependency_overrides[get_current_user] = MagicMock(return_value="test_user")
client = TestClient(app)


@patch("docqa.docqa.get_es_async_client", new_callable= lambda: MagicMock(return_value=MagicMock(
        indices=MagicMock(create=MagicMock(return_value=None)),
        create=MagicMock(return_value=None)
)))
@pytest.mark.asyncio
async def test_create_qa(mock_get_async_client):

    mock_client = AsyncMock()
    mock_client.indices.create.return_value = None
    mock_client.create.return_value = None

    mock_get_async_client.return_value = mock_client

    sample_input = {
        "name": "testing",
        "description": "for testing case"
    }

    test_id = "docqa"

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", "/docqa", json=sample_input, params=params)

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")

    data = res.json()
    assert data["message"] == "new DocQA session created."
    assert data["id"].startswith(test_id)
    assert res.status_code == 200


@patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
@pytest.mark.asyncio
async def test_create_docqa_conflictError(mock_get_async_client):

    mock_client = AsyncMock()
    mock_client.indices.create = AsyncMock(return_value=True)
    mock_client.create = AsyncMock(side_effect=ConflictError("Conflict", meta={}, body={}))

    mock_get_async_client.return_value = mock_client

    sample_input = {
        "name": "error testing case",
        "description": "for error testing case"
    }

    params = {"args": "{}", "kwargs": "{}"}

    with pytest.raises(ValidationException) as excinfo:
        client.request("POST", "/docqa", json=sample_input, params=params)

    assert "knowledge base already exists" in str(excinfo.value).lower()


@pytest.mark.asyncio
async def test_add_files(tmp_path, mocker):
    # Override settings to use a temporary, writable directory.
    settings.docqa_storage_path = str(tmp_path / "docqa")
    settings.docqa_index_name = "test_index"
    settings.docqa_file_count_limit = 10
    settings.docqa_max_file_size = 10000

    # Use the mocker fixture to patch get_es_async_client
    mock_get_es_async_client = mocker.patch(
        "docqa.docqa.get_es_async_client", new_callable=MagicMock
    )

    mock_client = AsyncMock()
    mock_client.get.return_value = {"_source": {"files": []}}
    mock_client.update.return_value = None
    mock_get_es_async_client.return_value = mock_client

    mocker.patch("docqa.docqa.manager.async_process", new=AsyncMock(return_value=None))
    mocker.patch("docqa.docqa.async_update_files_status", new=AsyncMock(return_value=None))

    test_file_content = b"Test file content"
    files = [("files", ("testfile.txt", test_file_content, "text/plain"))]

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("POST", "/docqa/files/testkb", files=files, params=params)

    print(f"API response: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200
    data = res.json()
    assert "message" in data
    assert data["message"] == "New files added to DocQA session."
    assert "files" in data


@pytest.mark.asyncio
async def test_delete_files_success(mocker):

    test_kb = "test_kb_delete_success"
    file_to_delete_id = "file_to_delete_1"
    file_to_keep_id = "file_to_keep_1"
    file_to_delete_path = "/path/to/file_to_delete_1.txt"
    file_to_keep_path = "/path/to/file_to_keep_1.txt"
    test_docqa_index = "test_docqa_index_for_delete"
    test_fulltext_index = f"{test_kb}_fulltext_index"

    mock_get_es_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)

    mock_client = AsyncMock()
    mock_get_es_async_client.return_value = mock_client

    mock_settings = mocker.patch("docqa.docqa.settings")
    mock_settings.docqa_index_name = test_docqa_index

    mock_client.get.return_value = {
        "_source": {
            "files": [
                {"id": file_to_delete_id, "path": file_to_delete_path},
                {"id": file_to_keep_id, "path": file_to_keep_path},
            ]
        }
    }

    mock_client.delete_by_query.return_value = AsyncMock()
    mock_client.update.return_value = AsyncMock()

    request_body = DeleteFilesRequest(ids=[file_to_delete_id])

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("DELETE", f"/docqa/files/{test_kb}", json=request_body.__dict__, params=params)

    print("RESPONSE JSON", json.dumps(res.json(), indent=4))

    assert res.status_code == 200
    data = res.json()
    assert data == {"message": f"Files deleted form DocQA session successfully."}


@pytest.mark.asyncio
async def test_delete_files_notFoundError(mocker):

    test_kb = "test_kb_delete_not_found"
    existing_file_id = "file_existing_1"
    missing_file_id = "file_not_existing_1"
    existing_file_path = "/path/to/file_existing_1.txt"
    test_docqa_index = "test_docqa_index_for_delete_not_found"

    mock_get_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)

    mock_client = AsyncMock()
    mock_get_async_client.return_value = mock_client

    mock_settings = mocker.patch("docqa.docqa.settings")
    mock_settings.docqa_index_name = test_docqa_index

    mock_client.get.return_value = {
        "_source": {"files": [{"id": existing_file_id, "path": existing_file_path}]}
    }
    mock_client.delete_by_query.return_value = None
    mock_client.update.return_value = None

    request_body = DeleteFilesRequest(ids=[existing_file_id, missing_file_id])

    with pytest.raises(ValidationException) as exc_info:
        await delete_files(
            kb=test_kb,
            input=request_body,
            user_id="any_user_id"
        )

    exc = exc_info.value
    assert exc.field == "ids"
    assert missing_file_id in exc.message


@patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
@pytest.mark.asyncio
async def test_delete_kb(mock_get_async_client):

    mock_client = AsyncMock()
    mock_client.indices.delete.return_value = None
    mock_client.delete.return_value = None
    mock_get_async_client.return_value = mock_client

    test_kb = "test_kb"

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("DELETE", f"/docqa/{test_kb}", params=params)

    print("Response JSON:", json.dumps(res.json(), indent=4))

    assert res.status_code == 200
    data = res.json()
    assert "message" in data
    assert f"{test_kb} deleted successfully." in data["message"]


@patch("docqa.docqa.serialize_files", new=lambda files: files)
@patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
@pytest.mark.asyncio
async def test_status(mock_get_async_client):

    mock_client = AsyncMock()
    mock_client.get.return_value = {
        "_id": "test_kb",
        "_source": {
            "name": "test kb",
            "user_id": "test_user",
            "description": "test knowledge base",
            "created_at": 1234,
            "files": [{"id": "file1", "filename": "file1.txt"}]
        }
    }

    mock_get_async_client.return_value = mock_client

    params = {"args": "{}", "kwargs": "{}"}
    res = client.request("GET", "/docqa/test_kb", params=params)
    print("Response JSON:", json.dumps(res.json(), indent=4))

    assert res.status_code == 200
    data = res.json()
    assert "kb" in data

    kb = data["kb"]
    assert kb["id"] == "test_kb"
    assert kb["name"] == "test kb"
    assert kb["user_id"] == "test_user"
    assert kb["description"] == "test knowledge base"
    assert kb["created_at"] == 1234
    assert kb["files"] == [{"id": "file1", "filename": "file1.txt"}]


'''
@pytest.mark.asyncio
async def test_get_doc_file_success(mocker):

    test_user = "test_user"
    test_kb = "test_kb_success"
    test_file_id1 = "test_file_1"
    test_file_id2 = "test_file_2"
    test_file_name1 = "test_file1.pdf"
    test_file_name2 = "test_file2.pdf"
    test_file_path1 = "/path/test_file1.pdf"
    test_file_path2 = "/path/test_file2.pdf"
    test_index = "test_index_success"

    mocker.patch("docqa.docqa.get_current_user", return_value=test_user)
    mocker.patch("os.path.exists", return_value=True)

    mock_os_stat = mocker.patch("os.stat")
    # mock_stat_result = MagicMock()
    # mock_stat_result.st_mode = 33188
    # mock_stat_result.st_size = 12345  
    # mock_stat_result.st_mtime = 1678886400
    mock_os_stat.return_value = mock_stat_result

    mocker.patch("mimetypes.guess_type", return_value=("application/pdf", None))
    mocker.patch("docqa.docqa.get_documents_full_text_index", return_value="full_text_index")
    mock_get_es_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
    mock_client = AsyncMock()

    mock_client.get.return_value = {
        "_source": {
            "user_id": test_user,
            "files": [
                {"id": test_file_id1, "filename": test_file_name1, "path": test_file_path1},
                {"id": test_file_id2, "filename": test_file_name2, "path": test_file_path2}
            ]
        }
    }

    mock_get_es_async_client.return_value = mock_client
    mock_client.delete_by_query.return_value = None
    mock_client.update.return_value = None
    # mock_file_response = mocker.patch("docqa.docqa.FileResponse", return_value=Response(status_code=200))

    params = {"args": "{}", "kwargs": "{}"}
    res = client.get(f"/docqa/file/{test_kb}/{test_file_id1}", params=params)

    print("Response JSON:", json.dumps(res.json(), indent=4))

    assert res.status_code == 200
'''


@pytest.mark.asyncio
async def test_get_doc_file_full_text(mocker):

    settings.docqa_index_name = "test_index"
    mocker.patch("os.path.exists", return_value=False)

    mocker.patch("docqa.docqa.get_documents_full_text_index", return_value="full_text_index")

    mock_get_es_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
    mock_client = AsyncMock()

    first_call = {
        "_source": {
            "user_id": "test_user",
            "files": [
                {"id": "file1", "filename": "testfile.txt", "path": "/nonexistent/path.txt"}
            ]
        }
    }
    second_call = {"_source": {"text": "Full text of file"}}
    mock_client.get.side_effect = [first_call, second_call]
    mock_get_es_async_client.return_value = mock_client

    params = {"args": "{}", "kwargs": "{}"}
    res = client.get("/docqa/file/testkb/file1", params=params)

    assert res.status_code == 200
    assert "Content-Disposition" in res.headers
    assert res.headers.get("Content-Type").startswith("text/plain")
    assert res.text == "Full text of file"


@pytest.mark.asyncio
async def test_get_doc_file_kb_not_found(mocker):

    test_kb = "non_existent_kb"
    test_file_id = "any_file_id"
    test_docqa_index = "test_docqa_index_kb_not_found"

    mock_get_es_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
    mock_client = AsyncMock()
    mock_get_es_async_client.return_value = mock_client

    mock_client.get.side_effect = NotFoundError("KB not found in ES", meta={}, body={})

    mock_settings = mocker.patch("docqa.docqa.settings")
    mock_settings.docqa_index_name = test_docqa_index

    with pytest.raises(ValidationException) as exc_info:
        await get_doc_file(
            kb=test_kb,
            id=test_file_id,
            user_id="any_user_id"
        )

    exc = exc_info.value
    assert f"{test_kb} knowledge base not found." in str(exc)


@pytest.mark.asyncio
async def test_get_doc_file_unauthorized(mocker): 

    test_kb = "test_kb_unauthorized"
    test_file_id = "test_file_id1_unauthorized"
    test_docqa_index = "test_docqa_index_unauthorized"
    test_id = "test_user"
    unauthorized_user_id = "unauthorized_user1"

    mock_get_es_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
    mock_client = AsyncMock()
    mock_get_es_async_client.return_value = mock_client

    mock_client.get.return_value = {
        "_source": {
            "user_id": test_id,
            "files": [
                {"id": test_file_id,
                 "filename": "testfile.txt",
                 "path": "/nonexistent/path.txt"}
            ]
        }
    }

    mock_settings = mocker.patch("docqa.docqa.settings")
    mock_settings.docqa_index_name = test_docqa_index

    with pytest.raises(ValidationException) as exc_info:
        await get_doc_file(
            kb=test_kb,
            id=test_file_id,
            user_id=unauthorized_user_id
        )
    exc = exc_info.value

    assert "DocQA is not found" in str(exc)
    assert exc.status_code == 404


@pytest.mark.asyncio
async def test_get_doc_file_notFound_split_notFound(mocker):
    
    test_kb = "test_kb_notFound"
    test_file_id = "test_file_id"
    test_docqa_index = "test_docqa_notFound"
    test_kb_index = test_kb

    mock_get_es_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
    mock_client = AsyncMock()
    mock_get_es_async_client.return_value = mock_client

    first_call = {
        "_source": {
            "user_id": "test_user",
            "files": [
                {"id": "different_file", "filename": "different_file.txt", "path": "/path/different/txt"}
            ]
        }
    }
    second_call = NotFoundError("Split not found", meta={}, body={})

    mock_client.get.side_effect = [first_call, second_call]

    mock_settings = mocker.patch("docqa.docqa.settings")
    mock_settings.docqa_index_name = test_docqa_index

    with pytest.raises(ValidationException) as exc_info:
        await get_doc_file(
            kb=test_kb,
            id=test_file_id,
            user_id="test_user"
        )

    exc = exc_info.value
    assert f"{test_file_id} split not found." in str(exc)


@pytest.mark.asyncio
async def test_query_documents_success(mocker):

    test_kb = "test_kb_success"
    test_docqa_index = "test_docqa_index_queryDoc"
    test_fulltext_index = f"{test_kb}_fulltext_index"

    history_msg = [
        # role, content
        Message(role="user", content="Testing the endpoint"),
        Message(role="assistant", content="testing")
    ]
    next_query_msg = Message(role="user", content="another testing")
    all_msg = history_msg + [next_query_msg]

    mock_file_docs = [
        {"_source":
            {"id": "file1",
            "filename": "file1.txt",
            "path": "/path/to/file1.txt"
            }
        }
    ]

    mock_kb_docs = [
        {"_source": {"id": f"{test_kb}_split_1", "section_title": "Section 2", "file_id": "file1", "file_name_upload": "file1.txt", "file_path": "file:/path/to/file1.txt", "text": "Text of split 1"}},
        {"_source": {"id": f"{test_kb}_split_0", "section_title": "Section 1", "file_id": "file1", "file_name_upload": "file1.txt", "file_path": "file:/path/to/file1.txt", "text": "Text of split 0"}},
        {"_source": {"id": f"{test_kb}_split_2", "section_title": "Section 3", "file_id": "file2", "file_name_upload": "file2.pdf", "file_path": "file:/path/to/file2.pdf", "text": "Text of split 2"}},
    ]

    def doc_index_key(item):
        return int(item ["_source"]["id"].split('_')[-1])
    
    sorted_mock_kb_docs = sorted(mock_kb_docs, key=doc_index_key)

    mock_agent_ans = "testing"
    mock_agent_split_ids = [f"{test_kb}_split_1", f"{test_kb}_split_2"]

    mock_get_es_async_client = mocker.patch("docqa.docqa.get_es_async_client", new_callable=MagicMock)
    mock_client = AsyncMock()
    mock_get_es_async_client.return_value = mock_client

    mock_get_full_text_idx = mocker.patch("docqa.docqa.get_documents_full_text_index", return_value=test_fulltext_index)
    mock_get_docs = mocker.patch("docqa.docqa.get_docs", side_effect=[mock_file_docs, mock_kb_docs])

    mock_docQAAgent = mocker.patch("docqa.docqa.DocQAAgent")
    mock_agent = MagicMock()
    mock_docQAAgent.return_value = mock_agent

    mock_agent.run.return_value = [mock_agent_ans, mock_agent_split_ids]

    request_body = DocQAQueryRequest(messages=all_msg)
    params = {"args": "{}", "kwargs": "{}"}
    res = client.request(
        "POST",
        f"/docqa/query/{test_kb}",
        json=request_body.model_dump() if hasattr(request_body, "model_dump") else request_body.dict(),
        params=params
    )

    assert res.status_code == 200
    response_data = res.json()
    assert "answer" in response_data
    assert "results" in response_data
    assert "kbs" in response_data
    assert isinstance(response_data["answer"], str)
    assert isinstance(response_data["results"], list)
    assert isinstance(response_data["kbs"], list)
    assert response_data["kbs"] == [test_kb]

