import uvicorn
from helpers.settings import settings


def run():
    uvicorn.run(
        "docqa.api:app",
        host="0.0.0.0",
        port=settings.serving_port,
        reload=settings.test_mode,
        log_level=settings.log_level.lower(),
        workers=settings.serving_workers,
    )
