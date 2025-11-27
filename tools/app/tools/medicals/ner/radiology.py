from sparknlp.pretrained import PretrainedPipeline
from tools.manager import add_tools

from .base import BaseNERMedicalTool


@add_tools(
    name="extract_medical_radiology",
    description="A wrapper of Radiology NER tool. Useful for when you need to extract radiology named entities. Use this only when radiology related entities need to be extracted.",
    shot="extract the radiology related entities from the following text: sample text",
    enabled=False,
)
class RadiologyMedicalTool(BaseNERMedicalTool):
    def load(self):
        pipeline = PretrainedPipeline(
            "explain_clinical_doc_radiology", "en", "clinical/models"
        )
        return pipeline

    @property
    def label_col(self):
        return "radiology_ner_chunk"

    @property
    def assertion_col(self):
        return "assertion"

    @property
    def relation_col(self):
        return "relations"
