FROM python:3.12-slim

ARG NXF_VER=24.04.3
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl git ffmpeg ca-certificates openjdk-17-jre-headless \
    docker.io \
 && rm -rf /var/lib/apt/lists/*

# Nextflow
RUN curl -s https://get.nextflow.io | bash \
 && mv nextflow /usr/local/bin/ && chmod +x /usr/local/bin/nextflow

# (venv optional here; python image already fine)
WORKDIR /app
COPY api/requirements.txt /app/
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY api /app

ENV NXF_HOME=/nxfcache
RUN mkdir -p /repo /data/in /data/out /workdir $NXF_HOME

EXPOSE 8080
CMD ["python", "-m", "uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8080"]
