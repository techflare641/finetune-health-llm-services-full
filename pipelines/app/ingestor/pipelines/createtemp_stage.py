from ingestor.pipelines.base.stage import BaseStage
import uuid


class CreateTempFileStage(BaseStage):
    def transform(self, row, index):
        content = row["text"]
        file_name = f"{uuid.uuid4()}.md"
        with open(file_name, "w", encoding="utf-8") as file:
            file.write(content)
        return {
            **row,
            "temp_path": file_name
        }

