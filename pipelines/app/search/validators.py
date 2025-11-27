from functools import wraps

from fastapi.responses import JSONResponse
from helpers.cache import DEFAULT_CACHE
from helpers.elastic_utils import get_es_async_client
from helpers.settings import settings


def error_response(message="", field=None, status_code=400, **kwargs):
    if field:
        message = f"{field} validation failed. " + message
    return JSONResponse(
        {
            "error": {
                **kwargs,
                "message": message,
            }
        },
        status_code,
    )


def validation_error_to_json(request, exc):
    return error_response(
        message=exc.message, field=exc.field, status_code=exc.status_code, **exc.kwargs
    )


class ValidationException(Exception):
    def __init__(
        self,
        message: str = "An error occurred",
        field=None,
        status_code: int = 400,
        **kwargs,
    ):
        self.message = message
        self.field = field
        self.status_code = status_code
        self.kwargs = kwargs
        super().__init__(self.message)


def validate_kbs(func):
    @wraps(func)
    async def decorator(request, *args, **kwargs):
        if not hasattr(request, "ignore_unavailable") or not request.ignore_unavailable:
            if request.kbs:
                kbs_info = DEFAULT_CACHE.get("kbs_info")
                not_founds = []
                if kbs_info:
                    kbs_ids = [kb["id"] for kb in kbs_info]
                else:
                    client = get_es_async_client()
                    res_kbs = await client.mget(
                        index=settings.metadata_index_name,
                        body={"ids": request.kbs},
                    )
                    kbs_ids = list(
                        map(
                            lambda kb: kb["_id"],
                            filter(
                                lambda kb: kb.get("found"),
                                res_kbs["docs"] if "docs" in res_kbs else [],
                            ),
                        )
                    )
                for kb in request.kbs:
                    if kb not in kbs_ids:
                        not_founds.append(kb)
                if len(not_founds) > 0:
                    raise ValidationException(
                        message="Knowledge base not found!",
                        kbs=request.kbs,
                        status_code=404,
                    )
        return await func(request, *args, **kwargs)

    return decorator


__all__ = [
    "validate_kbs",
    "ValidationException",
    "validation_error_to_json",
    "error_response",
]
