from sparknlp.pretrained import PretrainedPipeline
from sparknlp_display import AssertionVisualizer
from tools.manager import add_tools

from .base import BaseNERMedicalTool

assertion_visualizer = AssertionVisualizer()


@add_tools(
    name="OncologyMedicalNER",
    description="A wrapper of General Medication NER tool. Useful for when you need to extract oncology related clinical named entities (e.g. staging, cancer dx, body site etc.) from patient notes. Use this only when oncological entities need to be extracted.",
    shot="extract the oncological named entities from the following text: sample text",
)
class OncologyMedicalTool(BaseNERMedicalTool):
    def load(self):
        pipeline = PretrainedPipeline(
            "explain_clinical_doc_oncology", "en", "clinical/models"
        )
        return pipeline

    @property
    def label_col(self):
        return "ner_oncology_chunk"

    @property
    def assertion_col(self):
        return "assertion"

    @property
    def relation_col(self):
        return "all_relations"
