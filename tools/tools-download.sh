#!/bin/bash
set -e
AWS_ACCESS_KEY_ID=$1
AWS_SECRET_ACCESS_KEY=$2
AWS_SESSION_TOKEN=$3

zip_file="model_data.zip"
s3_bucket=""
bucket_region="us-east-1"

echo "Downloading tools"
aws configure set aws_access_key_id "$AWS_ACCESS_KEY_ID"
aws configure set aws_secret_access_key "$AWS_SECRET_ACCESS_KEY"
aws configure set aws_session_token "$AWS_SESSION_TOKEN"
aws s3 cp "s3://$s3_bucket/tools/$zip_file" "$zip_file" --region "$bucket_region"

echo "Unzipping tools"
unzip "$zip_file"

rm "$zip_file"
