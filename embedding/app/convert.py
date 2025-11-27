import os

import torch
from transformers import AutoModel, AutoTokenizer

# Load the model and tokenizer
model_names = [
    "BAAI/bge-small-en-v1.5",
    "intfloat/e5-base-v2",
]  # Update with the correct Hugging Face model path if needed

models_dir = "/app/models"
os.makedirs(models_dir, exist_ok=True)


def save_onnx(model_name):
    model = AutoModel.from_pretrained(model_name)
    tokenizer = AutoTokenizer.from_pretrained(model_name)

    # Define input example and export path
    dummy_input = tokenizer("Example input text", return_tensors="pt")
    onnx_export_path = os.path.join(
        models_dir, (model_name.split("/")[1].replace("-", "_")) + ".onnx"
    )

    # Export the model to ONNX
    torch.onnx.export(
        model,  # Model instance
        (dummy_input["input_ids"], dummy_input["attention_mask"]),  # Model inputs
        onnx_export_path,  # Path to save the ONNX file
        input_names=["input_ids", "attention_mask"],  # Input tensor names
        output_names=["output"],  # Output tensor names
        dynamic_axes={
            "input_ids": {0: "batch_size", 1: "sequence"},
            "attention_mask": {0: "batch_size", 1: "sequence"},
            "output": {0: "batch_size", 1: "sequence"},
        },
        opset_version=14,  # ONNX opset version
    )

    print(f"ONNX model saved at {onnx_export_path}")


for model_name in model_names:
    save_onnx(model_name)

print(f"ONNX models converted.")
