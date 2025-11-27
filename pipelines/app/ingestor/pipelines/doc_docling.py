from ingestor.extractors.doc import extract_doc
from ingestor.pipelines.base.stage import BaseStage
from ingestor.pipelines.load_stage import LoadStage
from ingestor.pipelines.createtemp_stage import CreateTempFileStage
from ingestor.pipelines.docling import DoclingPipeline
from ingestor.pipelines.doclingsplit_stage import SplitDoclingStage
from ingestor.pipelines.mergesplit_stage import MergeSplitStage


class DocExtractStage(BaseStage):
    def transform(self, row, index):
        row["text"] = extract_doc(row["text"])
        return row


class DocDoclingPipeline(DoclingPipeline):
    def __init__(self, index_name):
        prep_stages = [LoadStage(is_binary=True), DocExtractStage(), CreateTempFileStage()]
        split_stages = [SplitDoclingStage(True), MergeSplitStage(True)]
        super().__init__(index_name=index_name, prep_stages=prep_stages, split_stages=split_stages)
