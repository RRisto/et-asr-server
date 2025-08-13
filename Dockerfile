# stays on Python 3.12, but uses Debian bookworm so openjdk-17 is available
FROM python:3.12-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    git \
    ffmpeg \
    openjdk-17-jre-headless \
    docker.io \
    bash \
 && rm -rf /var/lib/apt/lists/*

# Nextflow
RUN curl -s https://get.nextflow.io | bash \
 && mv nextflow /usr/local/bin/ \
 && chmod +x /usr/local/bin/nextflow

WORKDIR /app
COPY api/requirements.txt /app/
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY api /app

EXPOSE 8080
CMD ["python", "-m", "uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8080"]
