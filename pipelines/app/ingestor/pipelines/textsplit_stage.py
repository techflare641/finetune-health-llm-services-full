from helpers.settings import settings
from ingestor.pipelines.base.stage import BaseStage
from semchunk import chunk

class SplitTextStage(BaseStage):        
    def transform(self, row, index):
        del row["document"]
        return row

    def format(self, data):
        refs = []
        for row in data:
            text = row["text"]
            chunks = chunk(text, chunk_size=(settings.max_chunk_length + settings.min_chunk_length) / 2, token_counter=lambda str: len(str))
            
            for i, split in enumerate(chunks):
                doc = {
                    **row,
                    "text": split, 'headings': [],
                    "meta": {
                        **row.get("meta", {}),
                    },
                }
                yield doc