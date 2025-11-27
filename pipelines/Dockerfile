FROM python:3.11.9-slim-bookworm as pipelines-dependencies

RUN apt-get update && \
    apt-get install -y wget curl apt-transport-https gnupg antiword poppler-utils tesseract-ocr libpq-dev unzip && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Add Adoptium's repository
RUN wget -O - https://packages.adoptium.net/artifactory/api/gpg/key/public | apt-key add - && \
    echo "deb https://packages.adoptium.net/artifactory/deb $(awk -F= '/^VERSION_CODENAME/{print$2}' /etc/os-release) main" | tee /etc/apt/sources.list.d/adoptium.list

# Install Adoptium Temurin JDK 11
RUN apt-get update && \
    apt-get install -y temurin-11-jdk && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME environment variable
ENV JAVA_HOME /usr/lib/jvm/temurin-11-jdk-amd64

WORKDIR /app
COPY ./requirements.txt /app/requirements.txt
RUN pip3 install -r /app/requirements.txt
RUN pip3 install pyspark==3.4.0
RUN mkdir /app/tessdata && curl -LJo /app/tessdata/eng.traineddata https://github.com/tesseract-ocr/tessdata/raw/main/eng.traineddata

FROM pipelines-dependencies

# Download and extract MeSH XML file
RUN mkdir -p /app/data/mesh && \
    cd /app/data/mesh && \
    curl -L -o mesh.zip https://nlmpubs.nlm.nih.gov/projects/mesh/MESH_FILES/xmlmesh/desc2025.zip && \
    unzip mesh.zip && \
    find . -name "*.xml" -exec mv {} desc2025.xml \; && \
    rm mesh.zip && \
    ls -la && \
    chmod 644 desc2025.xml && \
    test -f desc2025.xml || exit 1

# Create volume and ensure data persists
VOLUME /app/data/mesh
RUN cp /app/data/mesh/desc2025.xml /tmp/desc2025.xml && \
    echo '#!/bin/sh\nif [ ! -f /app/data/mesh/desc2025.xml ]; then\n  cp /tmp/desc2025.xml /app/data/mesh/desc2025.xml\nfi\nchmod 644 /app/data/mesh/desc2025.xml\nexec "$@"' > /docker-entrypoint.sh && \
    chmod +x /docker-entrypoint.sh

COPY ./app /app
ENV PYTHONPATH "${PYTHONPATH}:/app"
ENTRYPOINT ["/docker-entrypoint.sh"]
CMD ["python3", "run.py"]