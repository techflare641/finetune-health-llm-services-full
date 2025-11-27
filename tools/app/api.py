from typing import Dict, Optional

from auth import check_api_key
from fastapi import APIRouter, Body, Depends, FastAPI
from fastapi.responses import JSONResponse
from logs import logger
from pydantic import BaseModel

from tools import ToolsManager

app = FastAPI()

secure_router = APIRouter(dependencies=[Depends(check_api_key)])


@app.exception_handler(Exception)
async def custom_exception_handler(request, exc):
    logger.exception(exc)
    logger.error(f"Something went wrong in {request.url}.")
    return JSONResponse(
        {
            "error": {
                "message": "Something went wrong. Please check logs for more information.",
            }
        },
        500,
    )

@secure_router.on_event("shutdown")
async def shutdown_event():
    ToolsManager.stop()


class SimpleInput(BaseModel):
    input: str
    configs: Optional[Dict[str, str]] = None


@secure_router.post("/tools/{tool}")
async def call_tool(tool: str, body: SimpleInput):
    if body.input:
        result, meta = await ToolsManager.async_call(tool, body.input, body.configs)
    else:
        logger.debug("Empty string input received.")
        result = meta = None
    return {"result": result, "meta": meta}


@secure_router.get("/tools")
async def tools():
    return {"results": ToolsManager.list()}


@secure_router.get("/tools/disabled")
async def tools():
    return {"results": list(filter(lambda x: not x["enabled"], ToolsManager.list()))}


@app.get("/")
async def index():
    return "Welcome to JSL Mediacal chatbot tools."


app.include_router(secure_router)
