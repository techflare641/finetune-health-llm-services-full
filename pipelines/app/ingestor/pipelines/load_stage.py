import os
from datetime import date

from ingestor.pipelines.base.stage import BaseStage


class LoadStage(BaseStage):
    def __init__(
        self,
        is_binary=False,
        content_field="content",
        timestamp_field="last_modification",
        year_field=None,
    ):
        self.is_binary = is_binary
        self.content_field = content_field
        self.timestamp_field = timestamp_field
        self.year_field = year_field

    def transform(self, row, index):
        if self.content_field in row:
            content = row[self.content_field]
            timestamp = row[self.timestamp_field]
        else:
            if self.is_binary:
                with open(row["path"], mode="rb") as f:
                    content = f.read()
            else:
                with open(row["path"], mode="r", encoding="ISO-8859-1") as f:
                    content = f.read()
            timestamp = os.path.getmtime(row["path"])
        year = (
            row[self.year_field]
            if self.year_field and self.year_field in row
            else date.fromtimestamp(timestamp).year
        )
        path = row["path"]
        file_name = os.path.basename(path)
        return {
            "text": content,
            "timestamp": int(timestamp),
            "year": year,
            "file_path": path,
            "file_id": row["file_id"],
            "file_name": row["file_name"],
            "segment_id": 0,
            "meta": {},
        }
