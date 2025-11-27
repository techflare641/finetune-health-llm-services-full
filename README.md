
# Setup


Make sure you install
- Docker
- Elasticsearch
- Kibana (Optional)

# LLM Services

to build image run 
`cd pipelines && docker build -t llm-services .`

specify required env varibles in a .env file

## Run Ingestor
`docker run -p 4040:4040 --env-file=.env --name llm-services-ingestor llm-services python3 run ingestor`

## Run Search API (query)
`docker run -p 8000:8000 --env-file=.env --name llm-services-ingestor llm-services python3 run search`

## Run Document QA
`docker run -p 8001:8000 --env-file=.env --name llm-services-ingestor llm-services python3 run docqa`

# Tools
to build tools run obtain a jsl license and run:
`docker build -t llm-services-tools --secret id=license,src=license.json  .`

to run tools you can specify license keys and other env varibles in a .env file and run
`docker run -p 8002:8000 --name llm-services-tools --env-file=.env.dev llm-services-tools`
