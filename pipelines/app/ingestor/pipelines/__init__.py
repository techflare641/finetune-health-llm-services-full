from .doc_docling import DocDoclingPipeline
from .markdown import MarkdownDocxPipeline
from .pdf_docling import PdfDoclingPipeline
from .text_docling import TextDoclingPipeline


def get_stable_pipeline(format, index_name):
    if format.endswith("txt"):
        return TextDoclingPipeline(index_name=index_name)
    if format.endswith("doc") or format.endswith("docx"):
        return DocDoclingPipeline(index_name=index_name)
    if format.endswith("md"):
        return MarkdownDocxPipeline(index_name=index_name)
    if format.endswith("pdf"):
        return PdfDoclingPipeline(index_name=index_name)
    raise ValueError(f"{format} is not supported yet.")

def get_pipeline(format, index_name):
    format = format.lower()
    return get_stable_pipeline(format, index_name)
