from typing import List, Literal, Union

from pydantic import BaseModel, conint, conlist, constr


class QueryRequest(BaseModel):
    titles: conlist(
        constr(strip_whitespace=True, min_length=1), min_length=1, max_length=10
    )
    kbs: conlist(constr(strip_whitespace=True, min_length=1), min_length=1)
    age: conint(ge=1, le=100) = None
    gender: Literal["male", "female", "other"] = None
    return_titles_only: bool = False
    size: conint(ge=1, le=10000) = 1000


class SectionRequest(BaseModel):
    doc_id: str
    kbs: conlist(constr(strip_whitespace=True, min_length=1), min_length=1)
    section_id: str  


class DocumentsRequest(BaseModel):
    kbs: conlist(constr(strip_whitespace=True, min_length=1), min_length=1)
    ids: List[str]
