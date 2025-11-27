from ingestor.extractors.docling import parse_splits_docling
from ingestor.pipelines.docling import DoclingPipeline
from ingestor.pipelines.load_stage import LoadStage
from ingestor.pipelines.createtemp_stage import CreateTempFileStage
from ingestor.pipelines.textsplit_stage import SplitTextStage
from ingestor.pipelines.mergesplit_stage import MergeSplitStage
 

class TextDoclingPipeline(DoclingPipeline):
    def __init__(self, index_name, split_stages=None):
        prep_stages = [LoadStage(), CreateTempFileStage()]
        split_stages = [SplitTextStage(), MergeSplitStage(False)]
        super().__init__(index_name=index_name, prep_stages=prep_stages, split_stages=split_stages, is_txt=True)