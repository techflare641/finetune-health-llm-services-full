from sparknlp.pretrained import PretrainedPipeline
from tools.manager import add_tools

from .base import BaseNERMedicalTool


@add_tools(
    name="extract_social_determinants_of_health",
    description="A wrapper of Social Determinants Of Health NER tool. Useful for when you need to extract social determinants of health entities. Use this only when social determinants of health related entities need to be extracted.",
    shot="extract the social determinants of health related entities from the following text: sample text",
    enabled=False,
)
class RadiologyMedicalTool(BaseNERMedicalTool):
    def load(self):
        pipeline = PretrainedPipeline(
            "explain_clinical_doc_sdoh", "en", "clinical/models"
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
