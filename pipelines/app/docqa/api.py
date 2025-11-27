import time

from botocore.exceptions import ClientError, NoCredentialsError, PartialCredentialsError
from fastapi import FastAPI, Request
from helpers.logs import logger
from search.validators import (
    ValidationException,
    error_response,
    validation_error_to_json,
)

from .elastic_utils import ConnectionError, NotFoundError, config_elastic_search

# configure elasticsearch
config_elastic_search()

app = FastAPI()
from .docqa import secure_router as docqa_router


@app.exception_handler(ValidationException)
async def validation_exception_handler(request, exc):
    return validation_error_to_json(request, exc)


@app.exception_handler(Exception)
async def custom_exception_handler(request, exc):
    logger.exception(exc)
    if any(
        isinstance(exc, c)
        for c in [NoCredentialsError, PartialCredentialsError, ClientError]
    ):
        logger.error("The provided AWS credentials is expired or not valid.")
        return error_response(
            "The provided AWS credentials is expired or not valid", status_code=400
        )
    if isinstance(exc, NotFoundError):
        logger.error("Resource not found in ES.")
        return error_response(
            "Requested resource not found. please try to upload docs again.",
            status_code=404,
        )
    if isinstance(exc, ConnectionError):
        logger.error("Cannot connect to ES nodes.")
        raise exc
    logger.error(f"Something went wrong in {request.url}.")
    return error_response(
        "Something went wrong. Please check logs for more information.", status_code=500
    )


async def log_requests(request: Request, call_next):
    try:
        start_time = time.time()
        return await call_next(request)
    finally:
        process_time = time.time() - start_time
        logger.debug(
            f"Request: {request.method} {request.url.path} completed in {process_time:.4f} seconds"
        )


app.middleware("http")(log_requests)


@app.get("/")
async def root():
    return {
        "message": "Welcome to DocQA APP! The endpoints here are meant to be used internally."
    }


app.include_router(docqa_router)
