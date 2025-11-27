import re
from typing import Dict, List, Literal, Optional, Union

from pydantic import BaseModel, validator

from .validators import *


def is_s3_path(path):
    return bool(re.match(r"^s3[an]?://.*$", path))


class CustomKBRequest(BaseModel):
    path: str
    types: List[str]
    credentials: Optional[Dict[str, str]] = None

    @validator("path")
    def validate_path(cls, value):
        if not is_s3_path(value):
            raise ValidationException(
                "only s3 path are acceptable.", field="path", path=value
            )
        value = re.sub(r"^s3n?://", "s3a://", value)
        return value

    @validator("credentials")
    def validate_credentials(cls, value, values):
        if is_s3_path(values["path"]):
            if value:
                if "aws_access_key_id" not in value:
                    raise ValidationException(
                        "aws_access_key_id is required for s3 credentials.",
                        field="credentials",
                    )
                if "aws_secret_access_key" not in value:
                    raise ValidationException(
                        "aws_secret_access_key is required for s3 credentials.",
                        field="credentials",
                    )
            return {
                "aws_access_key_id": value["aws_access_key_id"],
                "aws_secret_access_key": value["aws_secret_access_key"],
                "aws_session_token": value.get("aws_session_token"),
            }
        return None

    @validator("types")
    def validate_types(cls, value):
        valids = ["pdf", "json", "txt", "doc"]
        if not value:
            raise ValidationException(
                f"types is required.",
                field="types",
                types=value,
            )
        value = [type.lower() for type in value]
        for type in value:
            if type not in valids:
                raise ValidationException(
                    f"only {','.join(valids)} types are valid.",
                    field="types",
                    types=value,
                )
        return value


class PreviewKBRequest(CustomKBRequest):
    max_count: Optional[int] = 10000


class CreateKBRequest(CustomKBRequest):
    name: str
    function: Optional[str] = "medical_research"
    mode: Optional[str] = None
    description: Optional[str] = None

    @validator("mode")
    def validate_mode(cls, value, values):
        types_value = values["types"]
        if "pdf" in types_value:
            if value and value in ["auto", "ocr", "text"]:
                return value
            elif not value:
                return "auto"
        raise ValidationException(f"Mode {value} is support for {types_value} files.")


class BaseQueryRequest(BaseModel):
    query: Optional[str] = None
    top_k: Optional[int] = 10
    knn_candidates: Optional[int] = 10
    threshold: Optional[float] = 0.5
    include_meta: Optional[bool] = True
    should_boost_meta: Optional[bool] = True
    ignore_unavailable: bool = False


class BaseKBQueryRequest(BaseQueryRequest):
    from_date: Optional[Union[str, int]] = None
    to_date: Optional[Union[str, int]] = None
    since: Optional[Union[str, int]] = None
    until: Optional[Union[str, int]] = None
    journal_names: Optional[List[str]] = None
    authors: Optional[List[str]] = None
    embedding: Optional[str] = None


class KBQueryRequest(BaseKBQueryRequest):
    kbs: List[str]


class GetSplitsRequest(BaseModel):
    kbs: List[str]
    ids: List[str]


class CallFunctionRequest(KBQueryRequest):
    kbs: Optional[List[str]] = []
    query: Optional[str] = None


class CallLookupRequest(KBQueryRequest):
    kbs: Optional[List[str]] = None
    drugs: Optional[List[str]] = None
    sections: Optional[List[str]] = None
    query: Optional[str] = None


class RawQueryRequest(KBQueryRequest):
    query: dict
    request_type: Literal["count", "search"]
    sources: Optional[List[str]] = None
    from_: Optional[int] = None
    knn: Optional[dict] = None
    collapse: Optional[dict] = None


class EmbedTextsRequest(BaseModel):
    texts: List[str]
    embedding: Optional[str] = None


__all__ = [
    "is_s3_path",
    "BaseQueryRequest",
    "CustomKBRequest",
    "PreviewKBRequest",
    "CreateKBRequest",
    "CallFunctionRequest",
    "CallLookupRequest",
    "KBQueryRequest",
    "RawQueryRequest",
    "EmbedTextsRequest",
]
