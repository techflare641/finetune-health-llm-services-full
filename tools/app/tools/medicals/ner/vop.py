from sparknlp.pretrained import PretrainedPipeline
from tools.manager import add_tools

from .base import BaseNERMedicalTool


@add_tools(
    name="extract_voice_of_the_patient",
    description="A wrapper of Voice Of the Patient NER tool. Useful for when you need to extract voice of the patient entities. Use this only when voice of the patient related entities need to be extracted.",
    shot="extract the voice of the patient related entities from the following text: sample text",
    enabled=False,
)
class RadiologyMedicalTool(BaseNERMedicalTool):
    def load(self):
        pipeline = PretrainedPipeline(
            "explain_clinical_doc_vop", "en", "clinical/models"
        )
        return pipeline

    @property
    def label_col(self):
        return "merged_ner_chunk"

    @property
    def assertion_col(self):
        return "assertion"

    @property
    def relation_col(self):
        return "relations"
