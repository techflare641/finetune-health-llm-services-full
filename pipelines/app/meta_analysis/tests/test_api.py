import sys
import os
import json
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from meta_analysis.models import (
    MetaAnalysisExtractionRequest,
    MetaAnalysisRequest,
    SearchField,
    Operator
)

from meta_analysis.db_models import (
    MetaAnalysisReport
)

from meta_analysis.api import secure_router
from search.auth import check_api_key
from meta_analysis.api import secure_router, check_api_key, get_db, list_articles
from meta_analysis.query_factory import QueryFactory
from unittest.mock import AsyncMock, patch, MagicMock

@pytest.fixture
def sample_input():
    return MetaAnalysisRequest(
        kbs=[],  
        page_size= None,
        page_number= 1,
        search_terms= [
            {"terms": ["canine cutaneous histiocytoma","tumor"], "operator": Operator._and},
            {"terms": ["hybridization"], "operator": Operator._and},
            {"terms": ["Joshi"], "operator": Operator._not}
        ],
        search_fields=[SearchField.text, SearchField.title, SearchField.journal],
        sort=[],
        publication_type=[],
        year_from= 2020,
        year_to= 2024,
        impact_factor_from=None,
        impact_factor_to=None,
        h_idnex_from=None,
        h_index_to=None,
        is_public_article=True 
    )

@pytest.fixture
def sample_uuid(sample_input):
        data = sample_input.dict()
        data.update({
            "meta_history_id": "test_id1",
            "data_points": []
        })

        return MetaAnalysisExtractionRequest(**data)

app = FastAPI() # creating fastAPI instance
app.include_router(secure_router) # attach secure_router contains all endpoints

# overrides the api key check
app.dependency_overrides[check_api_key] = lambda: True

# creates asynchronous mock object
mock_db_instance = AsyncMock()


def override_get_db():
    yield mock_db_instance

app.dependency_overrides[get_db] = override_get_db

client = TestClient(app)


TEST_ID = "test_run_123"
TEST_API_KEY = "fake_key_123123"


@patch("meta_analysis.api.async_get_latest_run_id_status", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_get_job_id(mock_status):#, mock_db): # mock_status -> replacement for the function async_get_latest_run_id_status
    mock_status.return_value = {"run_id": TEST_ID, "status": "Completed"}
    params = {"args": "{}", "kwargs": "{}"}

    res = client.get(f"/metaanalysis/jobs/{TEST_ID}", params=params)

    print(f"API response status: {res.status_code}")
    print(f"API response JSON : {json.dumps(res.json(), indent=4)}")
    print(f"Mock Status called: {mock_status.called}")

    assert mock_status.called
    assert res.status_code == 200
    assert res.json() == {"run_id": TEST_ID, "status": "Completed"}


@patch("meta_analysis.api.async_get_latest_run_id_status", new_callable=AsyncMock)
@patch("meta_analysis.api.async_find_docs", new_callable=AsyncMock)
@patch("meta_analysis.api.postprocess", new_callable=MagicMock)
@patch("meta_analysis.api.generate_csv_report", new_callable=AsyncMock)
@patch("meta_analysis.api.get_db", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_get_list_report(
    mock_get_db,
    mock_genereate_csv_report,
    mock_postprocess,
    mock_find_docs,
    mock_get_latest_run_id_status
):
    mock_db_instance = AsyncMock()
    mock_get_db.return_value = mock_db_instance

    total_test_result = MagicMock()
    total_test_result.scalar.return_value = 0

    test_page_result = MagicMock()
    test_scalars = MagicMock()
    test_scalars.all.return_value = []
    test_page_result.scalars.return_value = test_scalars

    mock_db_instance.execute.side_effect = [total_test_result, test_page_result]

    async def find_doc(kbs, ids):
        yield []
    
    mock_find_docs.side_effect = find_doc
    mock_postprocess.side_effect = lambda x: []

    mock_get_latest_run_id_status.return_value = {
        "job_id": "test_id",
        "status": "completed"
    }

    params = {"args": "{}", "kwargs": "{}"}
    test_id = "test_id"
    res = client.request("GET", f"/metaanalysis/jobs/{test_id}", params=params)

    data = res.json()
    print(f"API response JSON: {json.dumps(data, indent=4)}")

    assert res.status_code == 200
    assert "job_id" in data
    assert data["job_id"] == "test_id"
    assert data["status"] == "completed"


# patch MetaAnalysisRequest model to have a "job_id" attribute if it doesn't
if not hasattr(MetaAnalysisRequest, "job_id"):
    MetaAnalysisReport.job_id = MagicMock(ilike=lambda pattern: pattern)

# test cases -> deleted, nothing to delete, error
@patch("meta_analysis.api.delete")
@pytest.mark.asyncio
async def test_delete_reports(mock_delete):

    mock_query = MagicMock()
    mock_delete.return_value = mock_query

    mock_delete_result = AsyncMock()
    mock_delete_result.row_count = 3

    mock_delete_result.rowcount = mock_delete_result.row_count

    mock_db_instance.execute.return_value = mock_delete_result
    mock_db_instance.execute.commit = AsyncMock()

    params = {"args": "{}", "kwargs": "{}"}
    res = client.delete(f"/metaanalysis/reports/{TEST_ID}", params=params)

    print(f"API status code: {res.status_code}")
    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200
    assert res.json() == {"message": "3 record(s) deleted"}



@patch("meta_analysis.api.get_all_jobs", return_value = {
    "running_job_ids": ["job_id_running1", "job_id_running2"],
    "queued_job_ids": ["job_id_queued1", "job_id_queued2"]
})
@pytest.mark.asyncio
async def test_get_list_queued_running_jobs(mock_get_all_jobs):

    params = {"args": "{}", "kwargs": "{}"}
    res = client.get("/metaanalysis/jobs", params=params)

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200
    assert res.json() == {
    "running_job_ids": ["job_id_running1", "job_id_running2"],
    "queued_job_ids": ["job_id_queued1", "job_id_queued2"]
    }


# delete success
@patch("meta_analysis.api.cancel_job", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_delete_job_success(mock_cancel_job):

    params = {"args": "{}", "kwargs": "{}"}
    mock_cancel_job.return_value = True
    res = client.delete(f"/metaanalysis/jobs/{TEST_ID}", params=params)

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200
    assert res.json() == {"message": f"Job {TEST_ID} canceled."}

# delete failed
@patch("meta_analysis.api.cancel_job", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_delete_job_failed(mock_cancel_job):

    mock_cancel_job.return_value = False

    params = {"args": "{}", "kwargs": "{}"}
    res = client.delete(f"/metaanalysis/jobs/{TEST_ID}", params=params)

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")
    
    assert res.status_code == 200
    assert res.json() == {"message": "No such job in queue or in progress"}

@patch("meta_analysis.api.cancel_all_jobs", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_delete_all_jobs(mock_cancel_all_jobs):

    mock_cancel_all_jobs.return_value = None
    params = {"args": "{}", "kwargs": "{}"}
    res = client.delete(f"/metaanalysis/jobs", params=params)

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200
    assert res.json() == {"message": f"All job(s) stopped"}

@patch("meta_analysis.api.get_es_async_client", new_callable=AsyncMock)
@patch("meta_analysis.api.retrieve", new_callable=AsyncMock)
@pytest.mark.asyncio
async def test_post_search_mataAnalysis_docs(mock_retrieve, mock_get_es_client, sample_input):

    mock_client = MagicMock()
    mock_get_es_client.return_value = mock_client

    dummy_res = {
        "hits": {
            "hits": [
                {"_source": "document1"},
                {"_source": "document2"}
            ]
        }
    }

    mock_retrieve.return_value = dummy_res
    params = {"args": "{}", "kwargs": "{}"}

    sample_in = sample_input
    res = client.request("POST", f"/metaanalysis/docs", params=params, json=sample_in.dict())

    print(f"API response API: {json.dumps(res.json(), indent=4)}")

    assert res.status_code == 200
    assert res.json() == dummy_res


@patch("meta_analysis.api.publish_job_update", new_callable=AsyncMock)
@patch("meta_analysis.api.list_articles", new_callable=AsyncMock)
@patch("meta_analysis.api.uuid.uuid4", return_value="33cc68c9-b51c-4f68-8271-9c91ad62f4ce")
@pytest.mark.asyncio
async def test_post_do_extraction(mock_uuid4, mock_list_article, mock_publish_job_update, sample_uuid):

    params = {"args": "{}", "kwargs": "{}"}
    payload = sample_uuid.dict()
    res = client.request("POST", f"/metaanalysis/jobs", json=payload, params=params)

    print(f"API response JSON: {json.dumps(res.json(), indent=4)}")

    short_uuid = "33cc68c9-b51c"
    expected_output = f"{payload['meta_history_id']}_{short_uuid}"

    print(expected_output)

    assert res.status_code == 200
    assert res.json() == {"success": True, "run_id": expected_output}

