import logging
import time
import numpy as np

from celery import Task
from settings import settings

logging.basicConfig(level=settings.log_level.upper())
logger = logging.getLogger(__name__)


class EmbeddingTask(Task):
    def __call__(self, *args, **kwargs):
        start_time = time.time()
        try:
            result = super().__call__(*args, **kwargs)
        finally:
            execution_time = time.time() - start_time
            logger.info(f"Task {self.name} completed in {execution_time:.2f} seconds.")
        return result
    
    def get_embedding(self, session, tokenizer, input_names, input_texts):
        """Reusable helper function for all tasks."""
        # Tokenize the input text
        inputs = tokenizer(
            input_texts, return_tensors="np", padding=True, truncation=True, max_length=510
        )

        # Run the model in batch mode
        outputs = session.run(
            None,
            {
                input_names["input_ids"].name: inputs["input_ids"],
                input_names["attention_mask"]
                .name: inputs["attention_mask"],
            },
        )

        # Convert outputs to a list of dictionaries if further processing is needed
        # Normalize embeddings to unit length (L2 normalization)
        normalized_outputs = [output / np.linalg.norm(output, axis=1, keepdims=True) for output in outputs[0]]
        embeddings = [output[0].tolist() for output in normalized_outputs]
        return embeddings
