from sparknlp.pretrained import PretrainedPipeline
from tools.manager import add_tools

from .base import BaseNERMedicalTool


@add_tools(
    name="extract_adverse_drug_events",
    description="A wrapper of Adverse Drug Events NER tool. Useful for when you need to extract adverse drug events named entities. Use this only when adverse drug events related entities need to be extracted.",
    shot="extract the adverse drug events related entities from the following text: sample text",
    enabled=False,
)
class RadiologyMedicalTool(BaseNERMedicalTool):
    def load(self):
        pipeline = PretrainedPipeline(
            "explain_clinical_doc_ade", "en", "clinical/models"
        )
        return pipeline

    @property
    def label_col(self):
        return "ner_ade_clinical_chunk"

    @property
    def assertion_col(self):
        return "assertion"

    @property
    def relation_col(self):
        return "relations"
