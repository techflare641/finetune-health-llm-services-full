from docling_core.transforms.chunker.hierarchical_chunker import HierarchicalChunker
from ingestor.pipelines.base.stage import BaseStage
from typing import List
from docling_core.types.doc.document import (
    DocItem,
    TextItem,
    CodeItem,
    ListItem,
    TableItem,
    PictureItem,
    DocItemLabel,
    GroupItem,
    SectionHeaderItem,
)

import re

def docitems_hash (items: List[DocItem]) -> str:
    return "###".join ([item.self_ref for item in items])

def docitems_to_markdown(items: List[DocItem], doc) -> str:
    """Convert a list of DocItems to markdown text."""

    mdtexts = []
    list_nesting_level = 0
    indent = 4

    def _append_text(text: str):
        mdtexts.append(text)

    for item in items:
        level = getattr(item, "level", 1)

        if isinstance(item, GroupItem) and item.label in ["LIST", "ORDERED_LIST"]:
            list_nesting_level += 1
            continue

        if isinstance(item, GroupItem):
            continue

        if isinstance(item, TextItem) and item.label == DocItemLabel.TITLE:
            _append_text(f"# {item.text.strip()}\n")

        elif isinstance(item, (TextItem, SectionHeaderItem)) and item.label == DocItemLabel.SECTION_HEADER:
            marker = "#" * max(level, 2)
            _append_text(f"{marker} {item.text.strip()}\n")

        elif isinstance(item, CodeItem):
            _append_text(f"```\n{item.text.strip()}\n```\n")

        elif isinstance(item, ListItem):
            list_indent = " " * (indent * (list_nesting_level - 1))
            marker = item.marker if item.enumerated else "-"
            _append_text(f"{list_indent}{marker} {item.text.strip()}")

        elif isinstance(item, TextItem) and item.label == DocItemLabel.FORMULA:
            if item.text.strip():
                _append_text(f"$$ {item.text.strip()} $$\n")
            else:
                _append_text("<!-- formula-not-decoded -->\n")

        elif isinstance(item, TextItem):
            _append_text(item.text.strip() + "\n")

        elif isinstance(item, TableItem):
            _append_text(item.caption_text(doc))
            _append_text("\n" + item.export_to_markdown() + "\n")

        elif isinstance(item, PictureItem):
            _append_text(item.caption_text(doc))
            _append_text(item.export_to_markdown())

        else:
            _append_text("<!-- unknown-item -->")

    return re.sub(r"\n\n\n+", "\n\n", "\n".join(mdtexts).strip())

class SplitDoclingStage(BaseStage):
    def __init__ (self, is_pdf = True):
        self.is_pdf = is_pdf
        self.document = None
        self.chunker = HierarchicalChunker()
        
    def transform(self, row, index):
        row["splits"] = self.chunker.chunk(row["document"])
        self.document = row["document"]
        del row["document"]
        return row

    def format(self, data):
        refs = []
        for row in data:
            for i, split in enumerate(row["splits"]):
                meta = split.meta
                doc_items = [doc_item.get_ref().resolve(self.document) for doc_item in meta.doc_items if doc_item.self_ref not in refs]
                if (not len(doc_items)):
                    continue
                refs += [doc_item.self_ref for doc_item in doc_items]
                text = docitems_to_markdown(doc_items, self.document)
                
                doc = {
                    **row,
                    "text": text, 'headings': meta.headings or [], 'captions': meta.captions,
                    "meta": {
                        **row.get("meta", {}),
                        "summary": ""
                    },
                }
                
                if self.is_pdf:
                    provs = []
                    page_no = 1
                    
                    for doc_item in doc_items:
                        for prov in doc_item.prov:
                            page_no = prov.page_no
                            page_size = self.document.pages [page_no].size
                            normalized = prov.bbox.normalized(page_size)
                            provs.append({
                                "left": normalized.l,
                                "top": 1 - normalized.t,
                                "width": normalized.width,
                                "height": normalized.height,
                            })
                    doc ["meta"]["prov"] = provs
                    doc ["meta"]["page_index"] = page_no - 1
                del doc["splits"]
                yield doc