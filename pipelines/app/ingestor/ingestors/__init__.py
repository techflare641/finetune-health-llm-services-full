import re

from helpers.settings import settings as BaseSettings

from .base import BaseIngestor
from .cigna import CignaPdfIngestor
from .doc import DocIngestor
from .jsl import (
    CustomKBArticlesIngestor,
    SpecialtyDocsIngestor,  
    JslDrugLeafletIngestor,
    JslDrugLeafletSectionIngestor,
    JslMdpiIngestor,
    JslMedRxivIngestor,
    JslBioRxivIngestor,
    JslPubmedIngestor,
    JslSemanticScholarIngestor,
)
from .json import JsonSplitterIngestor
from .pdf import PdfIngestor
from .text import TextIngestor


def get_ingestor_for_path(
    read_path: str,
    file_type=None,
    save_path=None,
    settings=None,
    is_custom=False,
    index_last_update=None,
) -> BaseIngestor:
    if not settings:
        settings = BaseSettings
    path = read_path.rstrip("/*").lower()
    if not file_type:
        file_type = re.split(r"[/.]", path)[-1]

    parameters = {
        "read_path": read_path,
        "save_path": save_path,
        "settings": settings,
        "file_type": file_type,
        "is_custom": is_custom,
        "index_last_update": index_last_update,
    }

    if file_type == "clinical_guidelines_specialties":
        if path.startswith(f"s3a://{settings.jsl_data_bucket}"):
            if "clinical_guidelines_specialties" in path:
             return SpecialtyDocsIngestor(**parameters)

    if file_type.endswith(("json", "xml", "parquet")):
        if path.startswith(f"s3a://{settings.jsl_data_bucket}"):
            if "ce-" in path:
                return CustomKBArticlesIngestor(**parameters)
            if "pubmed" in path:
                return JslPubmedIngestor(**parameters)
            if "drugleaflet_sections" in path:
                return JslDrugLeafletSectionIngestor(**parameters)
            if "drugleaflet" in path:
                return JslDrugLeafletIngestor(**parameters)
            if "mdpi" in path:
                return JslMdpiIngestor(**parameters)
            if "medrxiv" in path:
                return JslMedRxivIngestor(**parameters)
            if "biorxiv" in path:
                return JslBioRxivIngestor(**parameters)
            if "semanticscholar" in path:
                return JslSemanticScholarIngestor(**parameters)
            return JsonSplitterIngestor(**parameters)
        else:
            return JsonSplitterIngestor(**parameters)

    if any(file_type.endswith(ext) for ext in ["txt", "text"]):
        return TextIngestor(**parameters)

    if file_type.endswith("pdf"):
        # temporary for Cigna Insurance Plans
        if path.replace("/*.pdf", "").endswith("/cignainsuranceplans"):
            return CignaPdfIngestor(**parameters)
        return PdfIngestor(**parameters)

    if file_type.endswith("docx") or file_type.endswith("doc"):
        return DocIngestor(**parameters)

   

    raise ValueError(f"Cannot find any suitable ingestor for {read_path}.")
