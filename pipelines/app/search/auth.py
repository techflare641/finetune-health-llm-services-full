import os

from fastapi import HTTPException, Security
from fastapi.security.api_key import APIKeyHeader

API_KEY = os.environ.get("SEARCH_API_KEY", "d6e7954f-0c69-4d39-9a3c-c5caee86e9d1")

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def check_api_key(api_key_header: str = Security(api_key_header)):
    if api_key_header == API_KEY:
        return api_key_header
    else:
        raise HTTPException(status_code=403, detail="Could not validate API KEY")
