from typing import Dict

from logs import logger
from sparknlp_display import AssertionVisualizer, NerVisualizer
from tools.base import BaseTool
from tools.utils import clean_visualization

ner_visualizer = NerVisualizer()
assertion_visualizer = AssertionVisualizer()


class BaseNERMedicalTool(BaseTool):
    def explode_annotate(self, ann_result):
        """
        function to convert result object to json
        input: raw result
        output: processed result dictionary
        """
        result = []
        assertions = {}
        relations = {}
        if self.assertion_col:
            for anno in ann_result[0][self.assertion_col]:
                assertions[str(anno.begin)] = {
                    "assertion": anno.result,
                    "confidence": anno.metadata["confidence"],
                }
        if self.relation_col:
            for anno in ann_result[0][self.relation_col]:
                begin = str(anno.metadata["entity1_begin"])
                relations[begin] = anno
        for anno in ann_result[0][self.label_col]:
            begin = str(anno.begin)
            row = {
                "chunk": anno.result,
                "entity_label": anno.metadata["entity"],
                "entity_begin": begin,
                "entity_end": anno.end,
                "ner_confidence": anno.metadata["confidence"],
            }
            if self.relation_col:
                relation = relations.get(begin)
                row.update(
                    {
                        "related_to": relation.metadata["chunk2"] if relation else None,
                        "relation": relation.result if relation else None,
                        "relation_direction": relation.metadata["direction"]
                        if relation
                        else None,
                        "related_begin": relation.metadata["entity2_begin"]
                        if relation
                        else None,
                        "related_end": relation.metadata["entity2_end"]
                        if relation
                        else None,
                        "sentence": relation.metadata["sentence"] if relation else None,
                        "chunk_confidence": relation.metadata["chunk1_confidence"]
                        if relation
                        else None,
                        "relation_confidence": relation.metadata["confidence"]
                        if relation
                        else None,
                    }
                )
            if self.assertion_col:
                assertion = assertions.get(begin, {})
                row.update(
                    {
                        "assertion": assertion.get("assertion"),
                        "assertion_confidence": assertion.get("confidence"),
                    }
                )
            result.append(row)
        result = list(sorted(result, key=lambda r: r["entity_begin"]))
        return result

    @property
    def label_col(self):
        return "ner_chunk"

    @property
    def assertion_col(self):
        return "assertion"

    @property
    def relation_col(self):
        return "relations"

    def visualize_assertion(self, result):
        return assertion_visualizer.display(
            result[0],
            self.label_col,
            self.assertion_col,
            return_html=True,
        )

    def visualize_ner(self, result):
        return ner_visualizer.display(
            result[0],
            label_col=self.label_col,
            document_col="document",
            return_html=True,
        )

    def visualize(self, result):
        vis_html = None
        if self.assertion_col:
            try:
                vis_html = self.visualize_assertion(result=result)
            except Exception as e:
                logger.exception(e)
        if not vis_html:
            try:
                vis_html = self.visualize_ner(result=result)
            except Exception as e:
                logger.exception(e)
        if not vis_html:
            return result[0]["document"][0].result
        return vis_html

    def get_result(self, df, configs) -> str:
        viz = self.visualize(df)
        return clean_visualization(viz)

    def get_meta(self, df, configs):
        json_data = self.explode_annotate(df)
        return {"csv": self.to_csv(json_data), "json": json_data}

    def annotate(self, input: str, configs: Dict[str, str]):
        return self.pipeline.fullAnnotate(input)
