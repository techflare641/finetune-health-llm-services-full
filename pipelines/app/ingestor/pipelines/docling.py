from ingestor.pipelines.base.stage import BaseStage

import os
from datetime import date

from ingestor.extractors.docling import extract_docling_doc
from ingestor.pipelines.base.pipeline import BasePipeline
from ingestor.pipelines.base.stage import BaseStage
from ingestor.pipelines.storetoes_stage import StoreToEsStage
from ingestor.pipelines.metaadder_stage import MetaAdderStage

class DocumentConverterStage(BaseStage):
    def __init__(
        self,
        doc_field="document",
        timestamp_field="last_modification",
        year_field=None,
        is_txt=False,
    ):
        self.doc_field = doc_field
        self.timestamp_field = timestamp_field
        self.year_field = year_field
        self.is_txt = is_txt
        
    def transform(self, row, index):
        if self.doc_field in row:
            document = row[self.doc_field]
            timestamp = row[self.timestamp_field]
        else:
            if "temp_path" in row:
                if not self.is_txt:
                    document, markdown = extract_docling_doc(row["temp_path"], True)
                else:
                    document = None
                    markdown = row["text"]
                row["path"] = row["file_path"]
                os.remove(row["temp_path"])
            else:
                if not self.is_txt:
                    document, markdown = extract_docling_doc(row["path"], True)
                else:
                    document = None
                    markdown = row["text"]
            timestamp = os.path.getmtime(row["path"])
            
        year = (
            row[self.year_field]
            if self.year_field and self.year_field in row
            else date.fromtimestamp(timestamp).year
        )
        path = row["path"]
        file_name = os.path.basename(path)
        return {
            "document": document,
            "text": markdown,
            "timestamp": int(timestamp),
            "year": year,
            "file_path": path,
            "file_id": row["file_id"],
            "file_name": file_name,
            "file_name_upload": row["file_name"],
            "segment_id": 0,
            "meta": {
                "summary": "",
                "title": "",
                "topics": [],
            },
        }
        
class DoclingPipeline(BasePipeline):
    def __init__(self, index_name, prep_stages=None, split_stages=None, is_txt = False):
        if prep_stages == None:
            prep_stages = []
        stages = [
            *prep_stages,
            DocumentConverterStage(is_txt=is_txt),
            MetaAdderStage(index_name),
            StoreToEsStage(index_name, is_full_text=True),  # store full-text
            *split_stages,
            MetaAdderStage(index_name, id_only=True),
            StoreToEsStage(index_name),  # store splits
        ]
        super().__init__(stages)