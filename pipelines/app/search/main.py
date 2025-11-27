import uvicorn
from helpers.elastic_utils import create_metadata_index
from helpers.settings import settings
from script.create_mesh_index import create_mesh_keywords_index


def run():
    create_metadata_index()
    uvicorn.run(
        "search.api:app",
        host="0.0.0.0",
        port=settings.serving_port,
        reload=settings.test_mode,
        log_level=settings.log_level.lower(),
        workers=settings.serving_workers,
    )
