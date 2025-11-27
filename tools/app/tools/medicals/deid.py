import random
from typing import Dict

from sparknlp.pretrained import PretrainedPipeline
from sparknlp_jsl.annotator import *
from tools.base import BaseTool
from tools.manager import add_tools


class BaseDeidMedicalTool(BaseTool):
    def load(self):
        deid_pipeline = PretrainedPipeline(
            "clinical_deidentification_multi_mode_output", "en", "clinical/models"
        )
        deid_index = self.get_stage_index(
            deid_pipeline.model.stages, "DE-IDENTIFICATION"
        )
        deid_pipeline.model.stages[deid_index].setConsistentObfuscation(
            True
        ).setSameEntityThreshold(0.5).setSeed(random.randint(1, 99999))
        return deid_pipeline

    def get_stage_index(self, stages, key):
        for index, stage in reversed(list(enumerate(stages))):
            if key in str(stage):
                return index
        return None

    def get_meta(self, df, configs):
        return None


@add_tools(
    name="Deidentification",
    description="A wrapper of Deidentification tool. Useful for when you need to deidentify or mask sensitive information in patient notes, or remove PHI entities from the text",
    shot="deidentify the following text: sample text",
)
class DeidMedicalTool(BaseDeidMedicalTool):
    def annotate(self, input: str, configs: Dict[str, str]):
        return self.pipeline.fullAnnotate(input)

    def get_result(self, df, configs: Dict[str, str]) -> str:
        df = df[0]
        if "masked" in df:
            res = "\n".join(
                [obfuscated_text.result for obfuscated_text in df["masked"]]
            )
        else:
            res = "\n".join(
                [
                    obfuscated_text.metadata["masked"]
                    for obfuscated_text in df["obfuscated"]
                ]
            )
        res = res.replace("<PATIENT>", "<NAME>").replace("<DOCTOR>", "<NAME>")
        return res


@add_tools(
    name="Obfuscation",
    description="A wrapper of Obfuscation tool. Useful for when you need to obfuscate or anonymize sensitive information or PHI entities in patient notes or text",
    shot="anonymize/ obfuscate the following text: sample text",
)
class DeidObfuscateMedicalTool(BaseDeidMedicalTool):
    def annotate(self, input: str, configs: Dict[str, str]):
        return self.pipeline.fullAnnotate(input)

    def get_result(self, df, configs: Dict[str, str]) -> str:
        return "\n".join(
            [obfuscated_text.result for obfuscated_text in df[0]["obfuscated"]]
        )
