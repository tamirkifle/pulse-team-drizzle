# pulse-py (ADR-0004): one image for every ingestion Python service. Each
# service is a different `command:` in docker-compose.yml, not a different
# image - add a service's files here as it's built, never a second Dockerfile.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py .
COPY validator/*.py .
COPY ingest_sink/*.py .
CMD ["python", "-u", "connector.py"]
