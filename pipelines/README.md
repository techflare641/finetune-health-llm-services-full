# IR System

How we store documents in each required vector database and how we query/rerieve them.

## ois_sparknlp

This is a wrapper around sparknlp that is used to:

- preprocess the documents
- split the documents into paragraphs
- extract the embeddings
- extract the metadata
- extract entities (NER, Sentiment, anything that can be used later for filtering the results)
- store the embeddings alongside the metadata in the vector database

## Setup

run
`tilt up`

exposes

- Tilt UI http://localhost:10350
- Kibana http://0.0.0.0:5601 user=`elastic` pass=`espassword123!`
- elastic search https://localhost user=`elastic` pass=`espassword123!` cert_token=`./services/elasticsearch/` 
  - generate cert token : `docker cp compose-es01-1:/usr/share/elasticsearch/config/certs/es01/es01.crt ./services/elasticsearch/`
- search app http://0.0.0.0:8082/
