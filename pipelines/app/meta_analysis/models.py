from enum import Enum
from typing import Dict, List, Optional, Union

from pydantic import BaseModel, conint

FIELD_MAPPING = {
    "text": "text",
    "title": "title",
    "journal": "journal_info.fulljournalname",
    "h_index": "journal_info.h_index",
    "abstract": "abstract",
    "author_first": "authors.name",
    "author_last": "authors.name",
    "substances": "substances.substance_name",
    "mesh_terms": "mesh_terms.descriptor_name",
    "keywords": "keywords",
    "references": "references.citation",
}


class Operator(str, Enum):
    _and = "and"
    _or = "or"
    _not = "not"


class SearchTerm(BaseModel):
    operator: Operator
    terms: List[Union[str, 'SearchTerm']]


class BaseFieldEum(str, Enum):
    @property
    def field(self):
        return FIELD_MAPPING.get(self.value, self.value)


class SearchField(BaseFieldEum):
    text = "text"
    title = "title"
    journal = "journal"
    substances = "substances"
    mesh_terms = "mesh_terms"
    keywords = "keywords"
    references = "references"


class SortField(BaseFieldEum):
    h_index = "h_index"
    year = "year"
    journal_name = "journal_name"


class Sort(BaseModel):
    field: SortField
    asc: bool = True


class DataPoint(BaseModel):
    label: str
    prompt: str


class FilterRule(BaseModel):
    label: str
    rule: str


class Filter(BaseModel):
    inclusions: Optional[List[FilterRule]] = None
    exclusions: Optional[List[FilterRule]] = None

class ArticleIdentifier(BaseModel):
    article_id: str
    article_id_type: str


class MetaAnalysisRequest(BaseModel):
    kbs: List[str]
    case_sensitive: bool = False
    page_size: Optional[conint(ge=5, le=10000)] = 10
    page_number: Optional[conint(ge=0)] = 0
    search_terms: Optional[List[SearchTerm]] = None
    search_fields: Optional[List[SearchField]] = list(SearchField)
    sort: Optional[List[Sort]] = [Sort(field=SortField.year, asc=False)]
    publication_type: Optional[List[str]] = None
    year_from: Optional[int] = None
    year_to: Optional[int] = None
    impact_factor_from: Optional[float] = None
    impact_factor_to: Optional[float] = None
    h_idnex_from: Optional[float] = None
    h_index_to: Optional[float] = None
    is_public_article: Optional[bool] = None
    query_expansion: bool = True
    ignore_unavailable: bool = False
    article_identifiers: Optional[List[ArticleIdentifier]] = None

class MetaAnalysisExpandRequest(BaseModel):
    raw_query_string: str
    search_terms: Optional[List[SearchTerm]] = None

class MetaAnalysisDocsByIDRequest(BaseModel):
    kbs: Union[str, List[str]] 
    doc_ids: Union[str, List[str]]  


class MetaAnalysisExtractionRequest(MetaAnalysisRequest):
    meta_history_id: str
    data_points: List[DataPoint]
    filters: Optional[Filter] = None
    # If set to True via payload, only page_size number of documents will be extracted
    page_size_only: Optional[bool] = False


class MetaAnalysisReportRequest(BaseModel):
    sort: Optional[List[Sort]] = [Sort(field=SortField.year, asc=False)]
    page_number: Optional[int] = None
    page_size: Optional[int] = None
    format: Optional[str] = None


class MetaAnalysisLitratureRequest(BaseModel):
    ids: List[str]
