import json
from io import BytesIO

from pdf2image import convert_from_bytes
from pypdf import PdfReader
from pyspark import SparkFiles
from pytesseract import Output, image_to_data

from .text import DEFAULT_OVERLAP_SIZE, sliding_window


def get_index_by_key(array, key, value):
    for index, item in enumerate(array):
        if key in item and item[key] == value:
            return index
    return None


def extract_text(pdf_bytes):
    pdf_io = BytesIO(pdf_bytes)
    pdf_reader = PdfReader(pdf_io)
    for page in pdf_reader.pages:
        yield page.extract_text()


def extract_ocr(pdf_bytes, is_spark=True):
    images = convert_from_bytes(pdf_bytes)
    path = SparkFiles.get("tessdata") if is_spark else "/app/tessdata"
    metadata_keys = ["left", "top", "width", "height", "line_num", "word_num"]
    for image in images:
        width, height = image.size
        ocr = image_to_data(
            image, config=f"--tessdata-dir {path}", output_type=Output.DICT
        )
        extracted_text = ""
        metadata = []
        for i, text in enumerate(ocr["text"]):
            if not text.strip():
                continue
            m = {}
            for key in metadata_keys:
                value = ocr[key][i]
                # get relative coordinates
                if key in ["top", "height"]:
                    value /= height
                if key in ["left", "width"]:
                    value /= width
                m[key] = value
            m["char"] = len(extracted_text)
            metadata.append(m)
            extracted_text += text + " "
        yield extracted_text, metadata


def parse_pdf(pdf_bytes, mode="auto", encode_json=True, is_spark=True):
    pages = None
    metadata_list = None
    if mode == "auto" or mode == "text":
        pages = list(extract_text(pdf_bytes))
    if (mode == "auto" and not any(pages)) or mode == "ocr":
        pages, metadata_list = list(zip(*extract_ocr(pdf_bytes, is_spark=is_spark)))
    metadata_json = metadata_list or []
    if encode_json:
        metadata_json = json.dumps(metadata_json)
    return [pages, [metadata_json]]


def parse_splits(pages, metadata_json, encode_json=True):
    if encode_json:
        metadata_list = json.loads(metadata_json)
    else:
        metadata_list = metadata_json
    extracts = []
    length = len(pages)
    start_doc_index = 0
    for pi, page in enumerate(pages):
        if not page:
            continue
        text = page
        if pi < length - 1:
            next_page = pages[pi + 1]
            overlap = min(DEFAULT_OVERLAP_SIZE, len(next_page))
            if not text[-1].isspace():
                text += " "
            text += next_page[:overlap]
        splits = sliding_window(text)
        for split in splits:
            start = split["start"]
            end = split["end"]
            text = split["text"]
            start_doc_index += len(text)
            if text:
                metadata = None
                if metadata_list and len(metadata_list) > pi:
                    start_index = get_index_by_key(metadata_list[pi], "char", start)
                    end_index = get_index_by_key(metadata_list[pi], "char", end)
                    if end_index:
                        end_index += 1

                    metadata = {"coordinates": metadata_list[pi][start_index:end_index]}
                    if encode_json:
                        metadata = json.dumps(metadata)
                extracts.append([pi, start, start_doc_index, text, metadata])
    return extracts
