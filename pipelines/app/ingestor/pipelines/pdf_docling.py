from ingestor.pipelines.docling import DoclingPipeline
from ingestor.pipelines.doclingsplit_stage import SplitDoclingStage
from ingestor.pipelines.mergesplit_stage import MergeSplitStage

from helpers.settings import settings
    
class PdfDoclingPipeline(DoclingPipeline):
    def __init__(self, index_name, split_stages=None):
        split_stages = [SplitDoclingStage(), MergeSplitStage()]
        super().__init__(index_name=index_name, split_stages=split_stages)
