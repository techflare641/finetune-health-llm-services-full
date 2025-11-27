from .pdf import *


class CignaPdfIngestor(PdfIngestor):
    @property
    def function_name(self):
        return "cigna_policies"

    @property
    def extractors(self) -> Iterable[Transformer]:
        extractors = list(super().extractors)

        pdf_extractor = extractors[0]
        pdf_cols = pdf_extractor.getOutputCols()
        pdf_cols[0] = "original_text"
        pdf_extractor.setOutputCols(pdf_cols)

        metadataAdder = CignaMetaDataAdder(
            ["path", "original_text"],
            ["state", "plan", "text"],
            fileLabel="plan",
            dirLabel="state",
            shouldAddToText=True,
        )
        extractors.insert(1, metadataAdder)

        idAdder = extractors[-1]
        selects = idAdder.getSelects() + ["original_text"]
        idAdder.setSelects(selects)
        idAdder.setMetaData(idAdder.getMetaData() + ["plan", "state"])
        return extractors

    @property
    def ingestion_fields(self):
        fields = super().ingestion_fields
        fields.remove("text")
        return fields + [
            F.col("original_text").alias("text"),
            F.col("text").alias("embed_text"),
        ]
