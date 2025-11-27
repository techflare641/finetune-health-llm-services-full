from celery_config import app
from onnxruntime import InferenceSession
from settings import settings
from transformers import AutoTokenizer

from .base_task import EmbeddingTask

# Load the model and tokenizer once at worker startup
model_path = "/app/models/bge_small_en_v1.5.onnx"  # Path to the ONNX model file
session = tokenizer = input_names = None


def load():
    global session, tokenizer, input_names
    if not session:
        session = InferenceSession(model_path)
        session.intra_op_num_threads = settings.threads_count
        session.set_providers(
            ["CPUExecutionProvider"],
            [{"session_thread_pool_size": settings.threads_count}],
        )
        tokenizer = AutoTokenizer.from_pretrained("BAAI/bge-small-en-v1.5")
        # Check the input names and types expected by the model
        input_names = {inp.name: inp for inp in session.get_inputs()}


load()


@app.task(name="embeddings.bge_small_en_v1_5", base=EmbeddingTask)
def bge_small_en_v1_5(input_texts):
    """
    Celery task to process input text with the bge-base-v2 ONNX model.

    Args:
        input_text (str): The text to process.

    Returns:
        list: Model output.
    """
    return bge_small_en_v1_5.get_embedding(session, tokenizer, input_names, input_texts)
