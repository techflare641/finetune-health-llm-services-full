import numpy as np
from celery_config import app
from onnxruntime import InferenceSession
from settings import settings
from transformers import AutoTokenizer

from .base_task import EmbeddingTask

model_path = "/app/models/e5_base_v2.onnx"  # Path to the ONNX model file
session = tokenizer = input_names = None


def load():
    global session, tokenizer, input_names
    if not session:
        # Load the model and tokenizer once at worker startup
        session = InferenceSession(model_path)
        session.intra_op_num_threads = settings.threads_count
        session.set_providers(
            ["CPUExecutionProvider"],
            [{"session_thread_pool_size": settings.threads_count}],
        )
        tokenizer = AutoTokenizer.from_pretrained("intfloat/e5-base-v2")
        # Check the input names and types expected by the model
        input_names = {inp.name: inp for inp in session.get_inputs()}


load()


@app.task(name="embeddings.e5", base=EmbeddingTask)
def e5_base_v2(input_texts):
    """
    Celery task to process input text with the bge-base-v2 ONNX model.

    Args:
        input_text (str): The text to process.

    Returns:
        list: Model output.
    """
    return e5_base_v2.get_embedding(session, tokenizer, input_names, input_texts)
