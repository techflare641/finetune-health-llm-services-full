#!/bin/bash
set -e
model=$1
token=$2
AWS_ACCESS_KEY_ID=$3
AWS_SECRET_ACCESS_KEY=$4
SKIP_DOWNLOAD=$5
# AWS_SESSION_TOKEN=$5
VOLUME=$PWD/data

if [[ "$SKIP_DOWNLOAD" == "0" ]]; then
    echo "Downloading model $model"

    # Download Weights & Non Weight files with custom image
    docker build . -t model_downloader
    docker run -e MODEL=$model -e HUGGING_FACE_HUB_TOKEN=$token -v $VOLUME:/data  -v $VOLUME:/root/.cache/huggingface/hub --entrypoint /bin/bash model_downloader -c "python /upload_helper.py"
    docker run -v "$VOLUME":/data -e HUGGING_FACE_HUB_TOKEN="$token" model_downloader "$model"
fi

model_folder="models--${model//\//--}"
zip_file="$model_folder.gz"
s3_bucket="your s3 bucket"
bucket_region="us-east-1"

# Tar Zip the model folder
tar -czvf "$zip_file" "./data/$model_folder"


# Auth Upload to S3
echo "Starting Upload to s3://$s3_bucket/models/$zip_file"
aws configure set aws_access_key_id "$AWS_ACCESS_KEY_ID"
aws configure set aws_secret_access_key "$AWS_SECRET_ACCESS_KEY"
aws s3 cp "$zip_file" "s3://$s3_bucket/models/$zip_file" --region "$bucket_region"


#cleanup
rm "$zip_file"
rm -r "./data/$model_folder/"*
echo "Model uploaded successfully to s3://$s3_bucket/models/$zip_file"



