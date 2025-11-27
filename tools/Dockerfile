FROM python:3-slim-buster as tools-dependencies

# Update packages and install necessary dependencies
RUN apt-get update && apt-get install -y \
    default-jre jq \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Set environment variables
ENV JAVA_HOME /usr/lib/jvm/default-java

WORKDIR /app
COPY ./requirements.txt /app/requirements.txt
RUN pip3 install -r /app/requirements.txt

RUN mkdir -p /home/llm-services/.jars
# RUN --mount=type=secret,id=license,mode=0444 SPARK_NLP_LICENSE=$(jq -r .SPARK_NLP_LICENSE /run/secrets/license) python3 -c "import sparknlp_jsl; sparknlp_jsl.start('$(jq -r .SECRET /run/secrets/license)').stop()"

FROM tools-dependencies
COPY ./app /app
CMD ["python3", "main.py"]
