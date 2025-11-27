#!/bin/bash

export LC_ALL="en_US.UTF-8"
export LANG="en_US.UTF-8"

export VERSION="0.1.0"
export IMAGE="pipelines-ingestor-app"
export ingestor_NAME="pipelines-ingestor"
export SEARCH_NAME="pipelines-search-api"

if [[ "$1" == "" || "$1" == "--all" || "$1" == "--ingestor" ]]; then
    docker run --net=host --name "${ingestor_NAME}" --env run_mode=ingestor -v "$(pwd)/pipelines/data_in:/pipelines/data_in" "${IMAGE}:${VERSION}"
fi

if [[ "$1" == "" || "$1" == "--all" || "$1" == "--search" ]]; then
    docker run --net=host --name "${SEARCH_NAME}" --env run_mode=search "${NAME}:${VERSION}"
fi
