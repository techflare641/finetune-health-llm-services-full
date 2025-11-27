#!/bin/bash
export LC_ALL="en_US.UTF-8"
export LANG="en_US.UTF-8"
export VERSION="0.2.0"
export NAME="pipelines-ingestor-app"

docker build -t ${NAME}:${VERSION} -f Dockerfile .

# upload to kind cluster if --kind flag is passed
if [[ "$2" == "--kind" || "$2" == "-k" ]]; then
  kind load docker-image ${NAME}:${VERSION} --name llm
fi



