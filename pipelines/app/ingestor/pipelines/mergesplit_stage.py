from helpers.settings import settings
from ingestor.pipelines.base.stage import BaseStage

class MergeSplitStage(BaseStage):
    def __init__ (self, is_pdf = True):
        self.is_pdf = is_pdf
        
    def transform(self, row, index):
        return row

    def format(self, data):
        new_doc = None
        new_text = None
        new_headings = None
        new_page_index = None
        new_prov = None
        section_position = 0
        for row in data:
            if new_doc:
                merged_text = new_text + "\n\n" + row["text"]
                if len(merged_text) >= settings.max_chunk_length or (self.is_pdf and new_page_index != row ["meta"]["page_index"]):
                    yield {
                        **new_doc, "text": new_text, 'headings': " ".join(new_headings),
                        "meta": {
                            **new_doc.get("meta", {}), "prov":new_prov, "page_index":new_page_index,
                        },
                    }
                    new_doc = None
                else:
                    new_text = merged_text
                    new_headings += row ["headings"]
                    if self.is_pdf:
                        new_prov += row ["meta"]["prov"]
                    
                        
            if new_doc == None:
                new_doc = {
                    **row,
                    "meta": {
                        **row.get("meta", {}),
                        "section_position": section_position
                    },
                }
                section_position += 1
                
                new_text = row ["text"]
                new_headings = row ["headings"]
                if self.is_pdf:
                    new_page_index = row ["meta"]["page_index"]
                    new_prov = row ["meta"]["prov"]
            
            if new_doc and len (new_text) >= settings.min_chunk_length:
                yield {
                    **new_doc, "text": new_text, 'headings': " ".join(new_headings),
                    "meta": {
                        **new_doc.get("meta", {}), "prov":new_prov, "page_index":new_page_index,
                    },
                }
                new_doc = None
                
        if new_doc:
            yield {
                **new_doc, "text": new_text, 'headings': " ".join(new_headings),
                "meta": {
                    **new_doc.get("meta", {}), "prov":new_prov, "page_index":new_page_index,
                },
            }
            new_doc = None