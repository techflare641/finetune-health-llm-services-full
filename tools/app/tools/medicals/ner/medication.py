from sparknlp.pretrained import PretrainedPipeline
from tools.manager import add_tools

from .base import BaseNERMedicalTool


@add_tools(
    name="MedicationMedicalNER",
    description="A wrapper of Medication NER tool. Useful for when you need to extract medication / posology / dosage related named entities (e.g. drug, dosage, strength etc) from patient notes. Use this only when medication and poslogy related entities need to be extracted.",
    shot="extract the drug related entities from the following text: sample text",
)
class MedicationMedicalTool(BaseNERMedicalTool):
    def load(self):
        pipeline = PretrainedPipeline(
            "explain_clinical_doc_medication", "en", "clinical/models"
        )
        return pipeline

    @property
    def label_col(self):
        return "ner_posology_chunk"

    @property
    def assertion_col(self):
        return "assertion"

    @property
    def relation_col(self):
        return "relations"
