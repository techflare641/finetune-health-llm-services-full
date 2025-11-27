from typing import List, Optional

from pydantic import BaseModel
from search.models import BaseQueryRequest


class CreateDocQARequest(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None


class Message(BaseModel):
    role: str
    content: str


class DocQAQueryRequest(BaseQueryRequest):
    messages: List[Message]
    

class DeleteFilesRequest(BaseModel):
    ids: List[str]


def serialize_files(files):
    return [
        {
            "uuid": f["id"],
            "filename": f["filename"],
            "status": f["status"],
            "last_update": f["last_update"],
        }
        for f in files
    ]
