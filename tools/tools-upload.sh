#!/bin/bash
set -e
AWS_ACCESS_KEY_ID=$1
AWS_SECRET_ACCESS_KEY=$2
AWS_SESSION_TOKEN=$3
TOOLS_API_KEY=$4
VOLUME=$PWD/model_data

if [ ! -f ".env.dev" ]; then
  echo ".env.dev file not found!"
  exit 1
fi

if [ ! -f "license.json" ]; then
  echo "license.json file not found!"
  exit 1
fi

docker build -t tools --secret id=license,src=license.json  .

# Start the Docker container and wait for it to be ready
docker run -p 80:8000 --name tools --env-file=.env.dev -v $VOLUME:/root/cache_pretrained -d tools
sleep 10

# Fetch the list of tools
tools_response=$(curl -X 'GET' 'http://localhost/tools' -H 'accept: application/json' -H "X-API-Key: $TOOLS_API_KEY")

# Parse the tool names and endpoints using jq
tools=$(echo $tools_response | jq -r '.results[] | {name: .name, endpoint: .endpoint}')

# Iterate over each tool and make a POST request to load it
echo "$tools" | jq -c '.' | while read -r tool; do
  tool_name=$(echo $tool | jq -r '.name')
  tool_endpoint=$(echo $tool | jq -r '.endpoint')

  echo "TRIGGERING $tool_name DOWNLOAD"

  # Trigger loading of each tool
  curl -X 'POST' "http://localhost/tools/$tool_name" \
       -H 'Content-Type: application/json' \
       -H "X-API-Key: $TOOLS_API_KEY" \
       -d '{"input": ""}'

done

# Stop the Docker container
docker rm -f tools

sleep 3
echo "Zipping the model_data directory.."
zip_file="model_data.zip"
zip -r $zip_file ./model_data

echo "Uploading to S3..."

s3_bucket="your s3 bucket"
bucket_region="us-east-1"

# Auth Upload to S3
echo "Starting Upload to s3://$s3_bucket/models/$zip_file"
aws configure set aws_access_key_id "$AWS_ACCESS_KEY_ID"
aws configure set aws_secret_access_key "$AWS_SECRET_ACCESS_KEY"
aws configure set aws_session_token "$AWS_SESSION_TOKEN"
aws s3 cp "$zip_file" "s3://$s3_bucket/tools/$zip_file" --region "$bucket_region"

rm "$zip_file"




# Used to work but stopped, deprecated for now below
## Function to check if the server is online
#check_server() {
#  curl -s -o /dev/null -w "%{http_code}" http://localhost:80 | grep "200" > /dev/null
#  return $?
#}
#
#
## Poll the server until it is online
#echo "Waiting for the server to be online..."
#until check_server; do
#  echo -n "."
#  sleep 5
#done
#
#echo -e "\nServer is online!"