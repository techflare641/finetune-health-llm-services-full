FROM python:3.11.9-slim-bookworm

WORKDIR /app
COPY ./requirements.txt /app/requirements.txt

RUN pip3 install -r /app/requirements.txt --no-cache-dir

ENV MODEL_NAME="mixedbread-ai/mxbai-rerank-xsmall-v1"
ENV BATCH_SIZE="32"

ENTRYPOINT [ "sh", "-c", "infinity_emb v2 --model-id $MODEL_NAME --batch-size $BATCH_SIZE" ]
