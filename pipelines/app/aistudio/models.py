from enum import Enum
from typing import Dict, List, Literal, Optional, Union

from pydantic import BaseModel, validator
from search.validators import ValidationException


class QueryMode(str, Enum):
    SEMANTIC = "semantic"
    KEYWORD = "keyword"

class ArticleIdentifier(BaseModel):
    article_id: str
    article_id_type: str

class QueryRequest(BaseModel):
    query: Optional[str] = None
    size: Optional[int] = 10
    offset: Optional[int] = 0
    knn_candidates: Optional[int] = 10
    threshold: Optional[float] = 0.5
    include_meta: Optional[bool] = True
    should_boost_meta: Optional[bool] = True
    ignore_unavailable: bool = False
    since: Optional[Union[str, int]] = None
    until: Optional[Union[str, int]] = None
    journal_names: Optional[List[str]] = None
    authors: Optional[List[str]] = None
    embedding: Optional[str] = None
    kbs: List[str]
    mode: QueryMode = QueryMode.SEMANTIC
    article_identifiers: Optional[List[ArticleIdentifier]] = None

class ArticleIDRequest(BaseModel):
    article_ids: Union[str, List[str]]
    kbs: Union[str, List[str]]
    
    
