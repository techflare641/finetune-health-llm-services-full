import os
from huggingface_hub import HfApi, hf_hub_download
def download_model_non_weights(model_name):
    api = HfApi()
    info = api.model_info(model_name)
    bad_extensions = ['.safetensors','.bin','.pt']
    for file_info in info.siblings:
        if any(file_info.rfilename.endswith(ext) for ext in bad_extensions):
            continue
        print('Downloading', file_info.rfilename)
        hf_hub_download(model_name, filename=file_info.rfilename)

if __name__ == "__main__":
    # Download any non-weight files from hub.
    # TGI does not pre-download these and some are required like tokenizer.model
    model_name = os.environ.get("MODEL", None)
    print(f"Downloading non-weight files for {model_name}")
    if model_name is None:
        raise ValueError("MODEL_NAME environment variable not set")
    download_model_non_weights(model_name)
