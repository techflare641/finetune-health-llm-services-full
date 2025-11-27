import re
import unicodedata

from html2text import HTML2Text

DEFAULT_OVERLAP_SIZE = 128
DEFAULT_WINDOW_SIZE = 2048


def sliding_window(text: str, window_size: int = None, overlap_size: int = None):
    segments = []
    start = 0
    window_size = window_size or DEFAULT_WINDOW_SIZE
    overlap_size = overlap_size or DEFAULT_OVERLAP_SIZE
    text_len = len(text)
    dif = text_len - overlap_size
    if dif <= 0:
        return [{"start": 0, "end": len(text), "text": text}]
    while start < dif:
        end = start + window_size
        slice = text[start:end]
        fw = slice.find(" ") + 1 if start > 0 else 0
        lw = slice.rfind(" ") if text_len > end else None
        segment = slice[fw:lw]
        last_word_index = segment.rfind(" ")
        start_index = start + fw
        end_index = (
            (start_index + last_word_index + 1) if last_word_index > 0 else start_index
        )
        segments.append(
            {"start": start_index, "end": end_index, "text": segment.strip()}
        )
        start += window_size - overlap_size
    return segments


def sliding_window_list(text, window_size: int = None, overlap_size: int = None):
    return {
        s["start"]: s["text"]
        for s in sliding_window(
            text=text, window_size=window_size, overlap_size=overlap_size
        )
    }


def html2md(text):
    if not re.search(r"<[^>]*>", text):
        return text  # no HTML to convert
    html2text = HTML2Text()
    cleantext = re.sub(r"<(script|style)\b[^>]*>[\s\S]*?</\1\s*>", "", text)
    cleantext = html2text.handle(cleantext)
    cleantext = re.sub(r"\n\s+", "\n", cleantext).strip()
    cleantext = re.sub(r"\s+", " ", cleantext).strip()
    cleantext = (
        unicodedata.normalize("NFKD", cleantext)
        .encode("ASCII", "ignore")
        .decode("utf-8", "ignore")
    )
    cleantext = re.sub(r"[^\x20-\x7E]", "", cleantext)
    return cleantext
