FROM python:3.11-slim as embedding-dependencies
WORKDIR /app
RUN apt-get update && apt-get install -y build-essential libatlas-base-dev && apt-get clean && rm -rf /var/lib/apt/lists/*
COPY ./requirements.txt /app/requirements.txt
RUN pip3 install -r /app/requirements.txt

FROM embedding-dependencies as embedding-models
WORKDIR /app
RUN pip3 install onnx torch
COPY ./app/convert.py /app/convert.py
RUN python3 convert.py

FROM embedding-dependencies
COPY ./app /app
COPY --from=embedding-models /app/models /app/models
ENV PYTHONPATH "${PYTHONPATH}:/app"
CMD ["python3", "main.py"]
