from docling.document_converter import DocumentConverter, PdfFormatOption, WordFormatOption
from docling.datamodel.base_models import InputFormat
from docling.pipeline.simple_pipeline import SimplePipeline
from docling.pipeline.standard_pdf_pipeline import StandardPdfPipeline
from docling.datamodel.pipeline_options import PdfPipelineOptions, TableFormerMode
from docling.backend.pypdfium2_backend import PyPdfiumDocumentBackend
from docling.backend.msword_backend import MsWordDocumentBackend
from docling.chunking import HybridChunker
from docling_core.transforms.chunker import DocChunk, DocMeta


pipeline_options = PdfPipelineOptions(do_table_structure=True, do_ocr=False)
pipeline_options.table_structure_options.do_cell_matching = False
pipeline_options.table_structure_options.mode = TableFormerMode.ACCURATE

chunker = HybridChunker(tokenizer="BAAI/bge-small-en-v1.5")

def extract_docling_doc(file_path, is_ocr=False):
    pipeline_options.do_ocr = is_ocr
    
    doc_converter = DocumentConverter(
            allowed_formats=[
                InputFormat.PDF,
                InputFormat.DOCX,
                InputFormat.MD,
            ],
            format_options={
                InputFormat.PDF: PdfFormatOption(
                    pipeline_cls=StandardPdfPipeline, backend=PyPdfiumDocumentBackend, pipeline_options=pipeline_options
                ),
                InputFormat.DOCX: WordFormatOption(
                    pipeline_cls=SimplePipeline,  backend=MsWordDocumentBackend
                ),
            },
        )
    
    conv_res = doc_converter.convert(file_path)
    doc = conv_res.document
    markdown = conv_res.document.export_to_markdown()
    return [doc, markdown]

def parse_pdf_docling(pdf_bytes, mode="auto"):
    doc, markdown = None, None
    if mode == "auto" or mode == "text":
        doc, markdown = extract_docling_doc(pdf_bytes)
    if mode == "ocr":
        doc, markdown = extract_docling_doc(pdf_bytes,is_ocr=True)
    return [doc, markdown]


def merge_text(t1, t2):
    if t1 == "":
        return t2
    elif t2 == "":
        return t1
    else:
        return f"{t1} {t2}"

def merge_chunks_with_length(chunker, chunks):
    output_chunks = []
    window_start = 0
    window_end = 0
    num_chunks = len(chunks)
    while window_end < num_chunks:
        chunk = chunks[window_end]
        lengths = chunker._doc_chunk_length(chunk)
        headings_and_captions = (chunk.meta.headings, chunk.meta.captions)
        ready_to_append = False
        if window_start == window_end:
            current_headings_and_captions = headings_and_captions
            window_text = chunk.text
            window_other_length = lengths.other_len
            window_text_length = lengths.text_len
            window_items = chunk.meta.doc_items
            window_end += 1
            first_chunk_of_window = chunk
        elif (
            window_text_length + window_other_length + lengths.text_len
            <= chunker.max_tokens
        ):
            window_text = merge_text(window_text, chunk.text)
            window_text_length += lengths.text_len
            window_items = window_items + chunk.meta.doc_items
            window_end += 1
        else:
            ready_to_append = True

        if ready_to_append or window_end == num_chunks:
            if window_start + 1 == window_end:
                output_chunks.append(first_chunk_of_window)
            else:
                new_meta = DocMeta(
                    doc_items=window_items,
                    headings=current_headings_and_captions[0],
                    captions=current_headings_and_captions[1],
                    origin=chunk.meta.origin,
                )
                new_chunk = DocChunk(
                    text=window_text,
                    meta=new_meta,
                )
                output_chunks.append(new_chunk)
            window_start = window_end

    return output_chunks

def get_overall_box(bboxes):
    min_left = min(bbox.l for bbox in bboxes)
    max_top = max(bbox.t for bbox in bboxes)
    max_right = max(bbox.r for bbox in bboxes)
    min_bottom = min(bbox.b for bbox in bboxes)
    
    return {
        "left": min_left,
        "top": max_top,
        "right": max_right,
        "bottom": min_bottom
    }

def parse_splits_docling(doc, is_pdf=False):
    chunk_iter = chunker.chunk(doc)
    chunks = list(chunk_iter)
    
    output_chunks = merge_chunks_with_length(chunker, chunks)
    
    start_index = 0
    start_doc_index = 0
    extracts = []
    
    current_page_no = 0
    for chunk in output_chunks:
        
        if is_pdf:
            first_item_page_no = chunk.meta.doc_items[0].prov[0].page_no
            bboxes = [item.prov[0].bbox for item in chunk.meta.doc_items]
            overall_box = get_overall_box(bboxes)
            
            if first_item_page_no > current_page_no:
                start_index = 0
            
            metadata = {"coordinates": overall_box}

            extracts.append([first_item_page_no, start_index, start_doc_index, chunk.text, metadata])
            
            for item in chunk.meta.doc_items:
                page_no = item.prov[0].page_no
                if page_no > current_page_no:
                    current_page_no = page_no
                    start_index = 0
                start_index += item.prov[0].charspan[1]
        
            
        else:
            extracts.append([None, start_index, start_doc_index, chunk.text, None])
        
        start_doc_index += len(chunk.text)

    return extracts