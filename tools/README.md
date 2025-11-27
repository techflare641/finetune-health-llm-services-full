## Upload Tools for Airgap Deployment
```sh
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
AWS_SESSION_TOKEN=...
TOOLS_API_KEY=...
bash tools-upload.sh $MODEL $AWS_ACCESS_KEY_ID $AWS_SECRET_ACCESS_KEY $AWS_SESSION_TOKEN $TOOLS_API_KEY
```



## Download Tools for Airgap Deployment
```sh   
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
AWS_SESSION_TOKEN=...
bash tools-download.sh $MODEL $AWS_ACCESS_KEY_ID $AWS_SECRET_ACCESS_KEY $AWS_SESSION_TOKEN
```

## Start Airgap Tools container
```shell
# Mount the model_data directory to the container
VOLUME=$PWD/model_data
docker run -p 80:8000 --name tools --env-file=.env.dev -v $VOLUME:/root/cache_pretrained -d tools
```