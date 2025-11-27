from sparknlp.pretrained import PretrainedPipeline
from tools.manager import add_tools

from .base import BaseNERMedicalTool


@add_tools(
    name="GeneralMedicalNER",
    description="A wrapper of General Medical NER tool. Useful for when you need to extract general clinical named entities (e.g. age,m disease, condition, drug name, procedure, anatomy etc) from patient notes.",
    shot="extract the clinical named entities from the following text: sample text",
)
class GeneralMedicalTool(BaseNERMedicalTool):
    def load(self):
        pipeline = PretrainedPipeline(
            "explain_clinical_doc_granular", "en", "clinical/models"
        )
        return pipeline

    @property
    def label_col(self):
        return "jsl_ner_chunk"

    @property
    def assertion_col(self):
        return "assertion"

    @property
    def relation_col(self):
        return "all_relations"
