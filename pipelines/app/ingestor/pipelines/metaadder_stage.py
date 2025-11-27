import os

from ingestor.pipelines.base.stage import BaseStage


class MetaAdderStage(BaseStage):
    def __init__(self, id_prefix, id_only=False):
        super().__init__()
        self.id_prefix = id_prefix + "_" if id_prefix else ""
        self.id_only = id_only

    def get_file_id(self, row):
        if "file_id" in row:
            return row["file_id"]
        return os.path.splitext(os.path.basename(row["file_path"]))[0]

    def generateId(self, row, index):
        file_id = self.get_file_id(row)
        return f"{file_id}_{index}"

    def transform(self, row, index):
        return {
            **row,
            "id": self.generateId(row, index),
        }
