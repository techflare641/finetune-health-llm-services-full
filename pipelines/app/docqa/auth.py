import base64
from typing import Optional

import jwt
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from fastapi import Header
from helpers.settings import settings
from search.validators import ValidationException

from .elastic_utils import get_es_async_client

try:
    public_key = serialization.load_pem_public_key(
        base64.b64decode(settings.chatui_secret_key), backend=default_backend()
    )
except Exception:
    raise ValueError("No valid public key found for verifing chat ui requests.")


async def get_current_user(
    api_key: str = Header(..., alias="X-API-KEY"),
    user_id: Optional[str] = None,
    kb: Optional[str] = None,
):
    try:
        payload = jwt.decode(api_key, public_key, algorithms=["RS256"])
        if "user_id" not in payload:
            raise ValidationException(
                status_code=400, message="Token's payload is not valid."
            )
        if user_id is not None and payload["user_id"] != user_id:
            raise ValidationException(status_code=403, message="Invalid user id.")
        if kb:
            es = get_es_async_client()
            index = await es.get(index=settings.docqa_index_name, id=kb)
            if index["_source"]["user_id"] != payload["user_id"]:
                raise ValidationException(
                    status_code=403, message="User doesn't have access to the kb."
                )
        return payload["user_id"]
    except jwt.PyJWTError:
        raise ValidationException(
            status_code=403, message="Could not validate credentials."
        )
