AWS_ACCESS_KEY=""
AWS_SECRET_KEY=""
HG_TOKEN=""
# use for debug mode.
# if is set to 1 it will not download the file from hugging again.
SKIP_DOWNLOAD=0

MODELS="meta-llama/Meta-Llama-3.1-70B-Instruct meta-llama/Meta-Llama-3.1-70B-Instruct"
for model in $MODELS; do
    ./model-upload.sh "$model" "$HG_TOKEN" "$AWS_ACCESS_KEY" "$AWS_SECRET_KEY" "$SKIP_DOWNLOAD"
done